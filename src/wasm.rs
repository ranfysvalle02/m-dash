use std::{
    sync::{Arc, atomic::Ordering},
    time::{Duration, Instant},
};

use axum::{
    Json,
    extract::{Path, State},
    http::StatusCode,
};
use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64};
use bson::{Binary, Bson, Document, doc, spec::BinarySubtype};
use futures_util::StreamExt;
use moka::sync::Cache as SyncCache;
use mongodb::{Collection, options::ReplaceOptions};
use rand::{RngCore, SeedableRng, rngs::StdRng};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::Semaphore;
use wasmtime::{
    Caller, Config as WasmConfig, Engine, Extern, InstanceAllocationStrategy, InstancePre, Linker,
    Memory, Module, PoolingAllocationConfig, Store, StoreLimits, StoreLimitsBuilder,
};

use crate::{
    auth::AuthedUser,
    config::{AppState, MAX_ROOM_STATE_BYTES, bson_now},
    error::ApiError,
    projection::{PRIVATE_KEY, SECRET_KEY, project_state},
};

pub const MAX_WASM_BYTES: usize = 256 * 1024;
pub const MAX_WASM_MEMORY_BYTES: usize = 2 * 1024 * 1024;
pub const MAX_WASM_STACK_BYTES: usize = 256 * 1024;
pub const DEFAULT_WASM_FUEL: u64 = 1_000_000;
const MAX_WASM_OUTPUT_BYTES: usize = 40 * 1024;
const MAX_BOARD_CELLS: usize = 4096;
const MAX_KEY_BYTES: usize = 64;
const MAX_REJECT_BYTES: usize = 256;
const MAX_OBJECT_KEYS: usize = 256;
const EXEC_QUEUE_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone, Debug)]
pub struct ActiveHookMeta {
    pub mode: String,
    pub name: String,
    pub enforce_policy: bool,
    pub initial_state: Option<Value>,
    pub sha256: String,
    pub module_bytes: Arc<Vec<u8>>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WasmTemplate {
    pub id: &'static str,
    pub name: &'static str,
    pub summary: &'static str,
    pub suggested_mode: &'static str,
    pub initial_state: Value,
    pub sample_action: Value,
    pub wat: &'static str,
}

#[derive(Clone, Debug)]
pub struct ActionExecContext {
    pub room_code: String,
    pub mode: String,
    pub host_id: String,
    pub caller_id: String,
    pub caller_username: String,
    pub members: Vec<String>,
    pub state_version: i64,
    pub current_state: Value,
    pub action: Value,
    /// Seeds `mdash.random_u32`; fresh per live action, fixed in tests/simulator replays.
    pub seed: u64,
}

#[derive(Clone, Debug)]
pub struct ActionVerdict {
    pub next_state: Value,
    pub next_status: Option<String>,
    pub fuel_used: u64,
    pub duration_us: u64,
}

struct HookHostState {
    limits: StoreLimits,
    memory: Option<Memory>,
    /// Serialized lazily: most referees only use the typed getters, so the full
    /// input document is built only if the guest calls `input_len`/`read_input`.
    input_json: Option<Arc<[u8]>>,
    input_meta: InputMeta,
    caller_seat: i32,
    member_count: i32,
    members: Vec<String>,
    rng: StdRng,
    action: Value,
    working_state: Value,
    explicit_output: Option<Value>,
    next_room_status: Option<String>,
    rejected_reason: Option<String>,
}

struct InputMeta {
    room_code: String,
    mode: String,
    host_id: String,
    caller_id: String,
    caller_username: String,
    state_version: i64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct InputView<'a> {
    room_code: &'a str,
    mode: &'a str,
    host_id: &'a str,
    caller_id: &'a str,
    caller_username: &'a str,
    caller_seat: i32,
    member_count: i32,
    members: &'a [String],
    state_version: i64,
    state: &'a Value,
    action: &'a Value,
}

impl HookHostState {
    /// Must run before the first state mutation so the guest sees the pre-action state.
    fn ensure_input(&mut self) -> Arc<[u8]> {
        if let Some(bytes) = &self.input_json {
            return bytes.clone();
        }
        let view = InputView {
            room_code: &self.input_meta.room_code,
            mode: &self.input_meta.mode,
            host_id: &self.input_meta.host_id,
            caller_id: &self.input_meta.caller_id,
            caller_username: &self.input_meta.caller_username,
            caller_seat: self.caller_seat,
            member_count: self.member_count,
            members: &self.members,
            state_version: self.input_meta.state_version,
            state: &self.working_state,
            action: &self.action,
        };
        let bytes: Arc<[u8]> = serde_json::to_vec(&view).unwrap_or_default().into();
        self.input_json = Some(bytes.clone());
        bytes
    }

    /// Copy-on-write entry point for every state mutation.
    fn state_map_mut(&mut self) -> &mut Map<String, Value> {
        self.ensure_input();
        if !self.working_state.is_object() {
            self.working_state = Value::Object(Map::new());
        }
        match &mut self.working_state {
            Value::Object(map) => map,
            _ => unreachable!("working_state was just made an object"),
        }
    }
}

/// A validated module pre-linked against the sandboxed host API. Import resolution
/// and type checks happen once here, so each action only allocates a fresh store.
#[derive(Clone)]
pub struct CompiledHook {
    pre: InstancePre<HookHostState>,
}

pub struct WasmRuntime {
    engine: Engine,
    linker: Arc<Linker<HookHostState>>,
    modules_by_sha: SyncCache<String, CompiledHook>,
    meta_cache: SyncCache<(String, String), Option<ActiveHookMeta>>,
    exec_permits: Arc<Semaphore>,
    concurrency: usize,
    pooled: bool,
}

pub fn default_wasm_concurrency() -> usize {
    std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(2)
        .max(2)
}

fn engine_config(pooling_slots: Option<u32>) -> WasmConfig {
    let mut cfg = WasmConfig::new();
    cfg.consume_fuel(true);
    cfg.max_wasm_stack(MAX_WASM_STACK_BYTES);
    if let Some(slots) = pooling_slots {
        // Pre-reserved instance/memory slots: instantiation reuses warm memory instead
        // of mmap/munmap per action. Slots exceed the executor permits so a store is
        // never refused while a permit is held.
        let mut pool = PoolingAllocationConfig::new();
        pool.total_core_instances(slots)
            .total_memories(slots)
            .total_tables(slots * 2)
            .max_memories_per_module(1)
            .max_tables_per_module(2)
            .max_memory_size(MAX_WASM_MEMORY_BYTES)
            .table_elements(10_000);
        cfg.allocation_strategy(InstanceAllocationStrategy::Pooling(pool));
    }
    cfg
}

impl WasmRuntime {
    pub fn new() -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        Self::with_concurrency(default_wasm_concurrency())
    }

    /// `concurrency` caps simultaneous referee executions per process (one blocking
    /// thread each). Throughput scales with cores per node and with node count, since
    /// referees are stateless functions of (state, action).
    pub fn with_concurrency(
        concurrency: usize,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let concurrency = concurrency.clamp(1, 1024);
        let slots = (concurrency * 2 + 2) as u32;
        let (engine, pooled) = match Engine::new(&engine_config(Some(slots))) {
            Ok(engine) => (engine, true),
            Err(e) => {
                tracing::warn!(error = %e, "WASM pooling allocator unavailable; using on-demand");
                (Engine::new(&engine_config(None))?, false)
            }
        };
        let linker = Arc::new(build_sandboxed_linker(&engine)?);

        Ok(Self {
            engine,
            linker,
            modules_by_sha: SyncCache::builder()
                .max_capacity(1_000)
                .time_to_idle(Duration::from_secs(1800))
                .build(),
            meta_cache: SyncCache::builder()
                .max_capacity(10_000)
                .time_to_live(Duration::from_secs(30))
                .build(),
            exec_permits: Arc::new(Semaphore::new(concurrency)),
            concurrency,
            pooled,
        })
    }

    pub fn concurrency(&self) -> usize {
        self.concurrency
    }

    pub fn is_pooled(&self) -> bool {
        self.pooled
    }

    /// Compiles (on cache miss) and runs a hook on Tokio's blocking pool. A semaphore
    /// sized to the CPU count caps concurrent referees, so heavy hooks queue instead of
    /// starving the async workers that serve every other request.
    pub async fn run_isolated(
        self: &Arc<Self>,
        cache_sha256: Option<String>,
        module_bytes: Arc<Vec<u8>>,
        ctx: ActionExecContext,
        fuel_limit: u64,
    ) -> Result<Result<ActionVerdict, WasmRunError>, ApiError> {
        let permit = tokio::time::timeout(
            EXEC_QUEUE_TIMEOUT,
            self.exec_permits.clone().acquire_owned(),
        )
        .await
        .map_err(|_| {
            ApiError::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "wasm_busy",
                "WASM referees are saturated; retry shortly",
            )
        })?
        .map_err(|_| ApiError::internal("WASM executor unavailable"))?;

        let runtime = self.clone();
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let module = match cache_sha256 {
                Some(sha) => runtime.get_or_compile(&sha, &module_bytes)?,
                None => runtime.compile_and_validate(&module_bytes)?,
            };
            Ok(runtime.run_module(&module, ctx, fuel_limit))
        })
        .await
        .map_err(|e| ApiError::internal(format!("WASM executor task failed: {e}")))?
    }

    pub fn invalidate_hook(&self, app_id: &str, mode: &str) {
        self.meta_cache
            .invalidate(&(app_id.to_string(), mode.to_string()));
    }

    pub fn invalidate_all_meta(&self) {
        self.meta_cache.invalidate_all();
    }

    pub fn compile_and_validate(&self, raw_bytes: &[u8]) -> Result<CompiledHook, ApiError> {
        if raw_bytes.is_empty() || raw_bytes.len() > MAX_WASM_BYTES {
            return Err(ApiError::bad_request(format!(
                "WASM module must be between 1 byte and {} KB",
                MAX_WASM_BYTES / 1024
            )));
        }

        let module = Module::new(&self.engine, raw_bytes)
            .map_err(|e| ApiError::bad_request(format!("Invalid WebAssembly / WAT module: {e}")))?;

        let has_on_action = module.exports().any(|exp| {
            exp.name() == "on_action"
                && exp.ty().func().is_some_and(|f| {
                    f.params().len() == 0
                        && f.results().len() == 1
                        && matches!(f.results().next(), Some(wasmtime::ValType::I32))
                })
        });

        if !has_on_action {
            return Err(ApiError::bad_request(
                "Module must export `(func (export \"on_action\") (result i32))`",
            ));
        }

        let pre = self.linker.instantiate_pre(&module).map_err(|e| {
            ApiError::bad_request(format!(
                "Module imports do not match the mdash host API: {e}"
            ))
        })?;
        Ok(CompiledHook { pre })
    }

    pub fn get_or_compile(&self, sha256: &str, raw_bytes: &[u8]) -> Result<CompiledHook, ApiError> {
        if let Some(cached) = self.modules_by_sha.get(sha256) {
            return Ok(cached);
        }
        let compiled = self.compile_and_validate(raw_bytes)?;
        self.modules_by_sha
            .insert(sha256.to_string(), compiled.clone());
        Ok(compiled)
    }

    pub fn run_module(
        &self,
        module: &CompiledHook,
        ctx: ActionExecContext,
        fuel_limit: u64,
    ) -> Result<ActionVerdict, WasmRunError> {
        let started = Instant::now();
        let caller_seat = ctx
            .members
            .iter()
            .position(|u| u == &ctx.caller_id)
            .map(|idx| idx as i32)
            .unwrap_or(-1);
        let member_count = ctx.members.len() as i32;

        // The pre-action state moves into the store untouched; the first write
        // promotes it to the working copy (see `state_map_mut`).
        let host_state = HookHostState {
            limits: StoreLimitsBuilder::new()
                .memory_size(MAX_WASM_MEMORY_BYTES)
                .instances(1)
                .memories(1)
                .tables(2)
                .build(),
            memory: None,
            input_json: None,
            input_meta: InputMeta {
                room_code: ctx.room_code,
                mode: ctx.mode,
                host_id: ctx.host_id,
                caller_id: ctx.caller_id,
                caller_username: ctx.caller_username,
                state_version: ctx.state_version,
            },
            caller_seat,
            member_count,
            members: ctx.members,
            rng: StdRng::seed_from_u64(ctx.seed),
            action: ctx.action,
            working_state: ctx.current_state,
            explicit_output: None,
            next_room_status: None,
            rejected_reason: None,
        };

        let mut store = Store::new(&self.engine, host_state);
        store.limiter(|s| &mut s.limits);
        store
            .set_fuel(fuel_limit)
            .map_err(|e| WasmRunError::Trap(e.to_string(), 0, 0))?;

        let instance = module.pre.instantiate(&mut store).map_err(|e| {
            let used = fuel_limit.saturating_sub(store.get_fuel().unwrap_or(0));
            WasmRunError::Trap(
                format!("Instantiation failed: {e}"),
                used,
                started.elapsed().as_micros() as u64,
            )
        })?;

        let on_action = instance
            .get_typed_func::<(), i32>(&mut store, "on_action")
            .map_err(|e| {
                WasmRunError::Trap(
                    format!("Missing on_action() -> i32 export: {e}"),
                    0,
                    started.elapsed().as_micros() as u64,
                )
            })?;

        let code = match on_action.call(&mut store, ()) {
            Ok(rc) => rc,
            Err(trap) => {
                let remaining = store.get_fuel().unwrap_or(0);
                let used = fuel_limit.saturating_sub(remaining);
                let elapsed = started.elapsed().as_micros() as u64;
                if remaining == 0 || trap.to_string().contains("fuel") {
                    return Err(WasmRunError::FuelExhausted(used, elapsed));
                }
                return Err(WasmRunError::Trap(trap.to_string(), used, elapsed));
            }
        };

        let fuel_used = fuel_limit.saturating_sub(store.get_fuel().unwrap_or(0));
        let duration_us = started.elapsed().as_micros() as u64;
        let data = store.into_data();

        if let Some(reason) = data.rejected_reason {
            return Err(WasmRunError::Rejected(reason, fuel_used, duration_us));
        }
        if code != 0 {
            return Err(WasmRunError::Rejected(
                format!("Action rejected by referee (code {code})"),
                fuel_used,
                duration_us,
            ));
        }

        // Untouched state is returned as-is (moved, never cloned).
        let next_state = data.explicit_output.unwrap_or(data.working_state);

        validate_state_value(&next_state)
            .map_err(|msg| WasmRunError::Trap(msg, fuel_used, duration_us))?;

        Ok(ActionVerdict {
            next_state,
            next_status: data.next_room_status,
            fuel_used,
            duration_us,
        })
    }
}

#[derive(Debug)]
pub enum WasmRunError {
    Rejected(String, u64, u64),
    FuelExhausted(u64, u64),
    Trap(String, u64, u64),
}

impl WasmRunError {
    pub fn into_api_error(self, state: &AppState) -> ApiError {
        match self {
            WasmRunError::Rejected(reason, fuel, us) => {
                state
                    .metrics
                    .wasm_rejections
                    .fetch_add(1, Ordering::Relaxed);
                ApiError::unprocessable("rule_rejected", reason)
                    .with_data(json!({ "fuelUsed": fuel, "durationUs": us }))
            }
            WasmRunError::FuelExhausted(fuel, us) => {
                state.metrics.wasm_traps.fetch_add(1, Ordering::Relaxed);
                ApiError::unprocessable(
                    "wasm_fuel_exhausted",
                    "WASM room referee exceeded instruction fuel budget",
                )
                .with_data(json!({ "fuelUsed": fuel, "durationUs": us }))
            }
            WasmRunError::Trap(msg, fuel, us) => {
                state.metrics.wasm_traps.fetch_add(1, Ordering::Relaxed);
                ApiError::unprocessable("wasm_trap", format!("WASM room referee trapped: {msg}"))
                    .with_data(json!({ "fuelUsed": fuel, "durationUs": us }))
            }
        }
    }
}

fn build_sandboxed_linker(
    engine: &Engine,
) -> Result<Linker<HookHostState>, Box<dyn std::error::Error + Send + Sync>> {
    // Deliberately zero WASI: no filesystem, sockets, clocks, env, or randomness.
    let mut linker = Linker::new(engine);

    linker.func_wrap(
        "mdash",
        "input_len",
        |mut caller: Caller<'_, HookHostState>| -> i32 {
            caller.data_mut().ensure_input().len() as i32
        },
    )?;

    linker.func_wrap(
        "mdash",
        "read_input",
        |mut caller: Caller<'_, HookHostState>, dst_ptr: i32| -> i32 {
            if dst_ptr < 0 {
                return -1;
            }
            let Some(mem) = guest_memory(&mut caller) else {
                return -1;
            };
            let input = caller.data_mut().ensure_input();
            let dst = dst_ptr as usize;
            let slice = mem.data_mut(&mut caller);
            let Some(end) = dst.checked_add(input.len()) else {
                return -1;
            };
            if end > slice.len() {
                return -1;
            }
            slice[dst..end].copy_from_slice(&input);
            input.len() as i32
        },
    )?;

    linker.func_wrap(
        "mdash",
        "set_output",
        |mut caller: Caller<'_, HookHostState>, src_ptr: i32, len: i32| -> i32 {
            let Some(bytes) = read_guest_slice(&mut caller, src_ptr, len, MAX_WASM_OUTPUT_BYTES)
            else {
                return -1;
            };
            let Ok(parsed) = serde_json::from_slice::<Value>(&bytes) else {
                return -1;
            };
            if parsed.get("ok") == Some(&Value::Bool(false)) {
                let msg = parsed
                    .get("error")
                    .and_then(|v| v.as_str())
                    .unwrap_or("Rejected by referee")
                    .chars()
                    .take(MAX_REJECT_BYTES)
                    .collect::<String>();
                caller.data_mut().rejected_reason = Some(msg);
                return 0;
            }

            if let Some(obj) = parsed.as_object()
                && obj.contains_key("state")
                && obj
                    .keys()
                    .all(|k| matches!(k.as_str(), "ok" | "state" | "status"))
            {
                if let Some(status) = obj.get("status").and_then(|s| s.as_str()) {
                    if !matches!(status, "open" | "playing" | "closed") {
                        return -1;
                    }
                    caller.data_mut().next_room_status = Some(status.to_string());
                }
                caller.data_mut().explicit_output = obj.get("state").cloned();
                return 0;
            }

            caller.data_mut().explicit_output = Some(parsed);
            0
        },
    )?;

    linker.func_wrap(
        "mdash",
        "reject",
        |mut caller: Caller<'_, HookHostState>, src_ptr: i32, len: i32| {
            let msg = read_guest_slice(&mut caller, src_ptr, len, MAX_REJECT_BYTES)
                .and_then(|b| String::from_utf8(b).ok())
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| "Illegal action".into());
            caller.data_mut().rejected_reason = Some(msg);
        },
    )?;

    linker.func_wrap(
        "mdash",
        "caller_seat",
        |caller: Caller<'_, HookHostState>| -> i32 { caller.data().caller_seat },
    )?;

    linker.func_wrap(
        "mdash",
        "member_count",
        |caller: Caller<'_, HookHostState>| -> i32 { caller.data().member_count },
    )?;

    linker.func_wrap(
        "mdash",
        "state_get_i64",
        |mut caller: Caller<'_, HookHostState>, key_ptr: i32, key_len: i32, default: i64| -> i64 {
            let Some(key) = read_guest_key(&mut caller, key_ptr, key_len) else {
                return default;
            };
            extract_json_i64(caller.data().working_state.get(&key)).unwrap_or(default)
        },
    )?;

    linker.func_wrap(
        "mdash",
        "state_set_i64",
        |mut caller: Caller<'_, HookHostState>, key_ptr: i32, key_len: i32, val: i64| -> i32 {
            let Some(key) = read_guest_key(&mut caller, key_ptr, key_len) else {
                return -1;
            };
            if !is_safe_bson_key(&key) {
                return -1;
            }
            let map = caller.data_mut().state_map_mut();
            if map.len() >= MAX_OBJECT_KEYS && !map.contains_key(&key) {
                return -1;
            }
            map.insert(key, json!(val));
            0
        },
    )?;

    linker.func_wrap(
        "mdash",
        "action_get_i64",
        |mut caller: Caller<'_, HookHostState>, key_ptr: i32, key_len: i32, default: i64| -> i64 {
            let Some(key) = read_guest_key(&mut caller, key_ptr, key_len) else {
                return default;
            };
            extract_json_i64(caller.data().action.get(&key)).unwrap_or(default)
        },
    )?;

    // Server-generated randomness (seeded per action) for shuffles and dice.
    linker.func_wrap(
        "mdash",
        "random_u32",
        |mut caller: Caller<'_, HookHostState>| -> i32 { caller.data_mut().rng.next_u32() as i32 },
    )?;

    // `state.secret.<key>` — readable by the referee, never sent to any client.
    linker.func_wrap(
        "mdash",
        "secret_get_i64",
        |mut caller: Caller<'_, HookHostState>, key_ptr: i32, key_len: i32, default: i64| -> i64 {
            let Some(key) = read_guest_key(&mut caller, key_ptr, key_len) else {
                return default;
            };
            let state = &caller.data().working_state;
            extract_json_i64(state.get(SECRET_KEY).and_then(|s| s.get(&key))).unwrap_or(default)
        },
    )?;

    linker.func_wrap(
        "mdash",
        "secret_set_i64",
        |mut caller: Caller<'_, HookHostState>, key_ptr: i32, key_len: i32, val: i64| -> i32 {
            let Some(key) = read_guest_key(&mut caller, key_ptr, key_len) else {
                return -1;
            };
            set_nested_i64(caller.data_mut(), &[SECRET_KEY], &key, val)
        },
    )?;

    // `state.private.<uid of seat>.<key>` — visible only to the player in that seat.
    linker.func_wrap(
        "mdash",
        "private_get_i64",
        |mut caller: Caller<'_, HookHostState>,
         seat: i32,
         key_ptr: i32,
         key_len: i32,
         default: i64|
         -> i64 {
            let Some(key) = read_guest_key(&mut caller, key_ptr, key_len) else {
                return default;
            };
            let data = caller.data();
            let Some(uid) = seat_uid(&data.members, seat) else {
                return default;
            };
            extract_json_i64(
                data.working_state
                    .get(PRIVATE_KEY)
                    .and_then(|p| p.get(uid))
                    .and_then(|u| u.get(&key)),
            )
            .unwrap_or(default)
        },
    )?;

    linker.func_wrap(
        "mdash",
        "private_set_i64",
        |mut caller: Caller<'_, HookHostState>,
         seat: i32,
         key_ptr: i32,
         key_len: i32,
         val: i64|
         -> i32 {
            let Some(key) = read_guest_key(&mut caller, key_ptr, key_len) else {
                return -1;
            };
            let Some(uid) = seat_uid(&caller.data().members, seat).map(str::to_string) else {
                return -1;
            };
            set_nested_i64(caller.data_mut(), &[PRIVATE_KEY, &uid], &key, val)
        },
    )?;

    linker.func_wrap(
        "mdash",
        "board_len",
        |caller: Caller<'_, HookHostState>| -> i32 {
            caller
                .data()
                .working_state
                .get("board")
                .and_then(|b| b.as_array())
                .map(|a| a.len() as i32)
                .unwrap_or(0)
        },
    )?;

    linker.func_wrap(
        "mdash",
        "board_get",
        |caller: Caller<'_, HookHostState>, idx: i32| -> i64 {
            if idx < 0 {
                return -1;
            }
            caller
                .data()
                .working_state
                .get("board")
                .and_then(|b| b.as_array())
                .and_then(|a| a.get(idx as usize))
                .and_then(|v| extract_json_i64(Some(v)))
                .unwrap_or(-1)
        },
    )?;

    linker.func_wrap(
        "mdash",
        "board_set",
        |mut caller: Caller<'_, HookHostState>, idx: i32, val: i64| -> i32 {
            if idx < 0 || (idx as usize) >= MAX_BOARD_CELLS {
                return -1;
            }
            let idx = idx as usize;
            let map = caller.data_mut().state_map_mut();
            let entry = map
                .entry("board".to_string())
                .or_insert_with(|| Value::Array(Vec::new()));
            if !entry.is_array() {
                *entry = Value::Array(Vec::new());
            }
            if let Some(arr) = entry.as_array_mut() {
                if arr.len() <= idx {
                    arr.resize(idx + 1, json!(0));
                }
                arr[idx] = json!(val);
                return 0;
            }
            -1
        },
    )?;

    linker.func_wrap(
        "mdash",
        "set_room_status",
        |mut caller: Caller<'_, HookHostState>, status_code: i32| -> i32 {
            let status = match status_code {
                0 => "open",
                1 => "playing",
                2 => "closed",
                _ => return -1,
            };
            caller.data_mut().next_room_status = Some(status.to_string());
            0
        },
    )?;

    Ok(linker)
}

/// The exported memory, resolved once per store instead of by name on every host call.
fn guest_memory(caller: &mut Caller<'_, HookHostState>) -> Option<Memory> {
    if let Some(mem) = caller.data().memory {
        return Some(mem);
    }
    let mem = match caller.get_export("memory") {
        Some(Extern::Memory(m)) => m,
        _ => return None,
    };
    caller.data_mut().memory = Some(mem);
    Some(mem)
}

fn read_guest_slice(
    caller: &mut Caller<'_, HookHostState>,
    ptr: i32,
    len: i32,
    max_len: usize,
) -> Option<Vec<u8>> {
    if ptr < 0 || len < 0 || (len as usize) > max_len {
        return None;
    }
    let mem = guest_memory(caller)?;
    let start = ptr as usize;
    let end = start.checked_add(len as usize)?;
    let slice = mem.data(&*caller);
    if end > slice.len() {
        return None;
    }
    Some(slice[start..end].to_vec())
}

fn read_guest_key(caller: &mut Caller<'_, HookHostState>, ptr: i32, len: i32) -> Option<String> {
    let bytes = read_guest_slice(caller, ptr, len, MAX_KEY_BYTES)?;
    String::from_utf8(bytes).ok().filter(|s| !s.is_empty())
}

fn seat_uid(members: &[String], seat: i32) -> Option<&str> {
    usize::try_from(seat)
        .ok()
        .and_then(|i| members.get(i))
        .map(String::as_str)
}

/// Writes `val` at `state.<path...>.<key>`, creating intermediate objects as needed.
fn set_nested_i64(data: &mut HookHostState, path: &[&str], key: &str, val: i64) -> i32 {
    if !is_safe_bson_key(key) || path.iter().any(|p| !is_safe_bson_key(p)) {
        return -1;
    }
    let mut map = data.state_map_mut();
    for segment in path {
        if map.len() >= MAX_OBJECT_KEYS && !map.contains_key(*segment) {
            return -1;
        }
        let child = map
            .entry(segment.to_string())
            .or_insert_with(|| Value::Object(Map::new()));
        if !child.is_object() {
            *child = Value::Object(Map::new());
        }
        let Some(next) = child.as_object_mut() else {
            return -1;
        };
        map = next;
    }
    if map.len() >= MAX_OBJECT_KEYS && !map.contains_key(key) {
        return -1;
    }
    map.insert(key.to_string(), json!(val));
    0
}

fn extract_json_i64(val: Option<&Value>) -> Option<i64> {
    let v = val?;
    v.as_i64().or_else(|| {
        v.as_f64()
            .filter(|f| f.is_finite())
            .map(|f| f.trunc() as i64)
    })
}

fn is_safe_bson_key(key: &str) -> bool {
    !key.is_empty() && !key.starts_with('$') && !key.contains('\0') && !key.contains('.')
}

pub(crate) fn validate_state_value(val: &Value) -> Result<(), String> {
    let encoded = serde_json::to_vec(val).map_err(|e| e.to_string())?;
    if encoded.len() > MAX_ROOM_STATE_BYTES {
        return Err("Authoritative state output exceeds 32 KB limit".into());
    }
    fn check_keys(v: &Value, depth: usize) -> Result<(), String> {
        if depth > 16 {
            return Err("State nesting depth exceeds 16 levels".into());
        }
        match v {
            Value::Object(map) => {
                for (k, child) in map {
                    if !is_safe_bson_key(k) {
                        return Err(format!("Disallowed state field key: {k}"));
                    }
                    check_keys(child, depth + 1)?;
                }
            }
            Value::Array(items) => {
                for item in items {
                    check_keys(item, depth + 1)?;
                }
            }
            _ => {}
        }
        Ok(())
    }
    check_keys(val, 0)
}

pub fn validate_mode_slug(mode: &str) -> Result<String, ApiError> {
    let trimmed = mode.trim();
    if trimmed.is_empty()
        || trimmed.len() > 32
        || !trimmed
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
    {
        return Err(ApiError::bad_request(
            "Room mode must be 1..32 ASCII letters, digits, '-' or '_'",
        ));
    }
    Ok(trimmed.to_string())
}

// ---------------------------------------------------------------------------
// MongoDB Persistence & Multi-Node Cached Lookup
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpsertHookReq {
    pub name: Option<String>,
    pub wat: Option<String>,
    pub wasm_base64: Option<String>,
    pub enforce_policy: Option<bool>,
    pub initial_state: Option<Value>,
}

pub async fn upsert_mode_hook_internal(
    state: &AppState,
    app_id: &str,
    mode: &str,
    req: UpsertHookReq,
) -> Result<Value, ApiError> {
    let mode = validate_mode_slug(mode)?;
    if crate::rules::exists_for_mode(state, app_id, &mode).await? {
        return Err(ApiError::conflict(
            "mode_has_rules",
            format!(
                "Mode '{mode}' already has MongoDB rules. Remove them first (Studio → Game Rules); a mode uses one or the other."
            ),
            json!({}),
        ));
    }
    let name = req
        .name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty() && s.len() <= 80)
        .unwrap_or(&mode)
        .to_string();

    let (raw_bytes, format, wat_source) = decode_module_source(&req)?;

    let runtime = state.wasm.clone();
    let check_bytes = raw_bytes.clone();
    let compiled = tokio::task::spawn_blocking(move || runtime.compile_and_validate(&check_bytes))
        .await
        .map_err(|e| ApiError::internal(e.to_string()))??;

    let mut hasher = Sha256::new();
    hasher.update(&raw_bytes);
    let sha256 = hex::encode(hasher.finalize());
    state.wasm.modules_by_sha.insert(sha256.clone(), compiled);

    if let Some(init) = &req.initial_state {
        validate_state_value(init).map_err(ApiError::bad_request)?;
    }

    let enforce_policy = req.enforce_policy.unwrap_or(true);
    let now = bson_now();
    let mut doc = doc! {
        "appId": app_id,
        "mode": &mode,
        "name": &name,
        "format": format,
        "enforcePolicy": enforce_policy,
        "sha256": &sha256,
        "byteLength": raw_bytes.len() as i64,
        "moduleBytes": Binary {
            subtype: BinarySubtype::Generic,
            bytes: raw_bytes,
        },
        "updatedAt": now,
    };
    if let Some(wat) = &wat_source {
        doc.insert("watSource", wat);
    }
    if let Some(init) = &req.initial_state {
        doc.insert(
            "initialState",
            bson::to_bson(init).unwrap_or(Bson::Document(doc! {})),
        );
    }

    let coll: Collection<Document> = state.db.collection("room_hooks");
    coll.replace_one(doc! { "appId": app_id, "mode": &mode }, doc.clone())
        .with_options(ReplaceOptions::builder().upsert(true).build())
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;

    state.wasm.invalidate_hook(app_id, &mode);
    Ok(hook_doc_to_wire(&doc, true))
}

pub async fn get_mode_hook_internal(
    state: &AppState,
    app_id: &str,
    mode: &str,
) -> Result<Option<Value>, ApiError> {
    let mode = validate_mode_slug(mode)?;
    let coll: Collection<Document> = state.db.collection("room_hooks");
    let found = coll
        .find_one(doc! { "appId": app_id, "mode": &mode })
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;
    Ok(found.map(|d| hook_doc_to_wire(&d, true)))
}

pub async fn list_app_hooks_internal(
    state: &AppState,
    app_id: &str,
) -> Result<Vec<Value>, ApiError> {
    let coll: Collection<Document> = state.db.collection("room_hooks");
    let mut cursor = coll
        .find(doc! { "appId": app_id })
        .sort(doc! { "mode": 1 })
        .limit(50)
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;

    let mut out = Vec::new();
    while let Some(Ok(doc)) = cursor.next().await {
        out.push(hook_doc_to_wire(&doc, true));
    }
    Ok(out)
}

pub async fn delete_mode_hook_internal(
    state: &AppState,
    app_id: &str,
    mode: &str,
) -> Result<bool, ApiError> {
    let mode = validate_mode_slug(mode)?;
    let coll: Collection<Document> = state.db.collection("room_hooks");
    let res = coll
        .delete_one(doc! { "appId": app_id, "mode": &mode })
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;
    state.wasm.invalidate_hook(app_id, &mode);
    Ok(res.deleted_count > 0)
}

pub async fn get_active_hook_meta(
    state: &AppState,
    app_id: &str,
    mode: &str,
) -> Result<Option<ActiveHookMeta>, ApiError> {
    let key = (app_id.to_string(), mode.to_string());
    if let Some(cached) = state.wasm.meta_cache.get(&key) {
        return Ok(cached);
    }

    let coll: Collection<Document> = state.db.collection("room_hooks");
    let found = coll
        .find_one(doc! { "appId": app_id, "mode": mode })
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;

    let meta = found.and_then(|doc| {
        let bytes = match doc.get("moduleBytes")? {
            Bson::Binary(bin) => bin.bytes.clone(),
            _ => return None,
        };
        let initial_state = doc
            .get("initialState")
            .and_then(|b| bson::from_bson::<Value>(b.clone()).ok());
        Some(ActiveHookMeta {
            mode: doc.get_str("mode").ok()?.to_string(),
            name: doc.get_str("name").unwrap_or(mode).to_string(),
            enforce_policy: doc.get_bool("enforcePolicy").unwrap_or(true),
            initial_state,
            sha256: doc.get_str("sha256").ok()?.to_string(),
            module_bytes: Arc::new(bytes),
        })
    });

    state.wasm.meta_cache.insert(key, meta.clone());
    Ok(meta)
}

pub async fn execute_mode_hook(
    state: &AppState,
    app_id: &str,
    mode: &str,
    ctx: ActionExecContext,
) -> Result<ActionVerdict, ApiError> {
    let meta = get_active_hook_meta(state, app_id, mode)
        .await?
        .ok_or_else(|| {
            ApiError::not_found(format!("No WASM referee configured for room mode '{mode}'"))
        })?;

    let verdict = state
        .wasm
        .run_isolated(
            Some(meta.sha256.clone()),
            meta.module_bytes.clone(),
            ctx,
            state.cfg.wasm_fuel,
        )
        .await?
        .map_err(|err| err.into_api_error(state))?;

    state
        .metrics
        .wasm_executions
        .fetch_add(1, Ordering::Relaxed);
    Ok(verdict)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SimulateHookReq {
    pub wat: Option<String>,
    pub wasm_base64: Option<String>,
    pub state: Option<Value>,
    pub action: Option<Value>,
    pub caller_seat: Option<usize>,
    pub member_count: Option<usize>,
    pub seed: Option<u64>,
}

pub async fn simulate_hook_internal(
    state: &AppState,
    app_id: &str,
    mode: &str,
    req: SimulateHookReq,
) -> Result<Value, ApiError> {
    let (cache_sha256, module_bytes) = if req.wat.is_some() || req.wasm_base64.is_some() {
        let upsert_like = UpsertHookReq {
            name: None,
            wat: req.wat,
            wasm_base64: req.wasm_base64,
            enforce_policy: None,
            initial_state: None,
        };
        let (bytes, _, _) = decode_module_source(&upsert_like)?;
        (None, Arc::new(bytes))
    } else {
        let meta = get_active_hook_meta(state, app_id, mode)
            .await?
            .ok_or_else(|| {
                ApiError::not_found("No saved hook for this mode and no draft provided")
            })?;
        (Some(meta.sha256.clone()), meta.module_bytes.clone())
    };

    let member_count = req.member_count.unwrap_or(2).clamp(1, 16);
    let caller_seat = req.caller_seat.unwrap_or(0).min(member_count - 1);
    let members: Vec<String> = (0..member_count)
        .map(|i| format!("sim-player-{i}"))
        .collect();
    let seed = req.seed.unwrap_or_else(rand::random);
    let ctx = ActionExecContext {
        room_code: "SIM01".into(),
        mode: mode.to_string(),
        host_id: members[0].clone(),
        caller_id: members[caller_seat].clone(),
        caller_username: format!("p{}", caller_seat + 1),
        members,
        state_version: 1,
        current_state: req.state.unwrap_or_else(|| json!({})),
        action: req.action.unwrap_or_else(|| json!({})),
        seed,
    };

    let fuel_limit = state.cfg.wasm_fuel;
    let outcome = state
        .wasm
        .run_isolated(cache_sha256, module_bytes, ctx, fuel_limit)
        .await?;
    match outcome {
        Ok(verdict) => Ok(json!({
            "accepted": true,
            "state": verdict.next_state,
            "status": verdict.next_status,
            "fuelUsed": verdict.fuel_used,
            "fuelLimit": fuel_limit,
            "durationUs": verdict.duration_us,
            "seed": seed.to_string(),
        })),
        Err(WasmRunError::Rejected(reason, fuel, us)) => Ok(json!({
            "accepted": false,
            "code": "rule_rejected",
            "error": reason,
            "fuelUsed": fuel,
            "fuelLimit": fuel_limit,
            "durationUs": us,
        })),
        Err(WasmRunError::FuelExhausted(fuel, us)) => Ok(json!({
            "accepted": false,
            "code": "wasm_fuel_exhausted",
            "error": "Exceeded instruction fuel budget",
            "fuelUsed": fuel,
            "fuelLimit": fuel_limit,
            "durationUs": us,
        })),
        Err(WasmRunError::Trap(msg, fuel, us)) => Ok(json!({
            "accepted": false,
            "code": "wasm_trap",
            "error": msg,
            "fuelUsed": fuel,
            "fuelLimit": fuel_limit,
            "durationUs": us,
        })),
    }
}

fn decode_module_source(
    req: &UpsertHookReq,
) -> Result<(Vec<u8>, &'static str, Option<String>), ApiError> {
    if let Some(wat) = req.wat.as_ref().map(|s| s.trim()).filter(|s| !s.is_empty()) {
        if wat.len() > MAX_WASM_BYTES {
            return Err(ApiError::bad_request("WAT source exceeds 256 KB limit"));
        }
        return Ok((wat.as_bytes().to_vec(), "wat", Some(wat.to_string())));
    }
    if let Some(b64) = req
        .wasm_base64
        .as_ref()
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
    {
        let decoded = BASE64
            .decode(b64)
            .map_err(|_| ApiError::bad_request("Invalid base64 in wasmBase64"))?;
        if decoded.len() < 8 || &decoded[0..4] != b"\0asm" {
            return Err(ApiError::bad_request(
                "Uploaded binary does not start with valid \\0asm header",
            ));
        }
        if decoded.len() > MAX_WASM_BYTES {
            return Err(ApiError::bad_request("WASM binary exceeds 256 KB limit"));
        }
        return Ok((decoded, "wasm", None));
    }
    Err(ApiError::bad_request(
        "Provide either `wat` text source or `wasmBase64` binary",
    ))
}

fn hook_doc_to_wire(doc: &Document, include_wat: bool) -> Value {
    let initial_state = doc
        .get("initialState")
        .and_then(|b| bson::from_bson::<Value>(b.clone()).ok());
    let updated_at = doc
        .get_datetime("updatedAt")
        .ok()
        .and_then(|dt| dt.try_to_rfc3339_string().ok());
    let mut out = json!({
        "mode": doc.get_str("mode").unwrap_or(""),
        "name": doc.get_str("name").unwrap_or(""),
        "format": doc.get_str("format").unwrap_or("wat"),
        "enforcePolicy": doc.get_bool("enforcePolicy").unwrap_or(true),
        "sha256": doc.get_str("sha256").unwrap_or(""),
        "byteLength": doc.get_i64("byteLength").unwrap_or(0),
        "initialState": initial_state,
        "updatedAt": updated_at,
    });
    if include_wat && let Ok(wat) = doc.get_str("watSource") {
        out["watSource"] = Value::String(wat.to_string());
    }
    out
}

// ---------------------------------------------------------------------------
// Authenticated Runtime HTTP Handlers (/v1/rooms/modes/{mode}/hook)
// ---------------------------------------------------------------------------

pub async fn put_mode_hook(
    State(state): State<AppState>,
    AuthedUser { player, .. }: AuthedUser,
    Path(mode): Path<String>,
    Json(req): Json<UpsertHookReq>,
) -> Result<Json<Value>, ApiError> {
    if !player.is_privileged() {
        return Err(ApiError::forbidden(
            "Only game admin/owner roles can configure authoritative WASM room hooks",
        ));
    }
    let saved = upsert_mode_hook_internal(&state, &player.app_id, &mode, req).await?;
    Ok(Json(saved))
}

pub async fn get_mode_hook(
    State(state): State<AppState>,
    AuthedUser { player, .. }: AuthedUser,
    Path(mode): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let mut found = get_mode_hook_internal(&state, &player.app_id, &mode)
        .await?
        .ok_or_else(|| ApiError::not_found("No WASM hook configured for this mode"))?;
    if !player.is_privileged()
        && let Some(obj) = found.as_object_mut()
    {
        obj.remove("watSource");
        if let Some(init) = obj.get("initialState").cloned() {
            obj.insert("initialState".into(), project_state(&init, ""));
        }
    }
    Ok(Json(found))
}

pub async fn delete_mode_hook(
    State(state): State<AppState>,
    AuthedUser { player, .. }: AuthedUser,
    Path(mode): Path<String>,
) -> Result<Json<Value>, ApiError> {
    if !player.is_privileged() {
        return Err(ApiError::forbidden(
            "Only game admin/owner roles can delete WASM room hooks",
        ));
    }
    let deleted = delete_mode_hook_internal(&state, &player.app_id, &mode).await?;
    Ok(Json(json!({ "deleted": deleted })))
}

// ---------------------------------------------------------------------------
// Built-in Authoritative Referee Templates
// ---------------------------------------------------------------------------

pub const WAT_TURN_DUEL: &str = r#"(module
  ;; Turn-Alternating Race-to-21 Referee (sandboxed, zero WASI)
  (import "mdash" "caller_seat" (func $caller_seat (result i32)))
  (import "mdash" "member_count" (func $member_count (result i32)))
  (import "mdash" "state_get_i64" (func $state_get (param i32 i32 i64) (result i64)))
  (import "mdash" "state_set_i64" (func $state_set (param i32 i32 i64) (result i32)))
  (import "mdash" "action_get_i64" (func $action_get (param i32 i32 i64) (result i64)))
  (import "mdash" "reject" (func $reject (param i32 i32)))

  (memory (export "memory") 1)
  (data (i32.const 0)   "turn")
  (data (i32.const 8)   "total")
  (data (i32.const 16)  "moves")
  (data (i32.const 24)  "winner")
  (data (i32.const 32)  "step")
  (data (i32.const 48)  "Waiting for opponent to join")
  (data (i32.const 80)  "Match is already finished")
  (data (i32.const 112) "Not your turn")
  (data (i32.const 128) "Step must be 1, 2, or 3")

  (func (export "on_action") (result i32)
    (local $seat i32)
    (local $members i32)
    (local $step i64)
    (local $total i64)
    (local $next_turn i64)

    (local.set $members (call $member_count))
    (if (i32.lt_s (local.get $members) (i32.const 2))
      (then (call $reject (i32.const 48) (i32.const 28)) (return (i32.const 1))))

    (if (i64.ne (call $state_get (i32.const 24) (i32.const 6) (i64.const 0)) (i64.const 0))
      (then (call $reject (i32.const 80) (i32.const 25)) (return (i32.const 1))))

    (local.set $seat (call $caller_seat))
    (if (i64.ne (call $state_get (i32.const 0) (i32.const 4) (i64.const 0)) (i64.extend_i32_s (local.get $seat)))
      (then (call $reject (i32.const 112) (i32.const 13)) (return (i32.const 1))))

    (local.set $step (call $action_get (i32.const 32) (i32.const 4) (i64.const 0)))
    (if (i32.or (i64.lt_s (local.get $step) (i64.const 1)) (i64.gt_s (local.get $step) (i64.const 3)))
      (then (call $reject (i32.const 128) (i32.const 23)) (return (i32.const 1))))

    (local.set $total (i64.add (call $state_get (i32.const 8) (i32.const 5) (i64.const 0)) (local.get $step)))
    (drop (call $state_set (i32.const 8) (i32.const 5) (local.get $total)))
    (drop (call $state_set (i32.const 16) (i32.const 5)
      (i64.add (call $state_get (i32.const 16) (i32.const 5) (i64.const 0)) (i64.const 1))))

    (if (i64.ge_s (local.get $total) (i64.const 21))
      (then
        (drop (call $state_set (i32.const 24) (i32.const 6)
          (i64.add (i64.extend_i32_s (local.get $seat)) (i64.const 1)))))
      (else
        (local.set $next_turn
          (i64.rem_u
            (i64.add (i64.extend_i32_s (local.get $seat)) (i64.const 1))
            (i64.extend_i32_u (local.get $members))))
        (drop (call $state_set (i32.const 0) (i32.const 4) (local.get $next_turn)))))

    (i32.const 0)
  )
)"#;

pub const WAT_TIC_TAC_TOE: &str = r#"(module
  ;; Authoritative 3x3 Tic-Tac-Toe Referee (checks turn, bounds, occupancy & 8 win lines)
  (import "mdash" "caller_seat" (func $caller_seat (result i32)))
  (import "mdash" "member_count" (func $member_count (result i32)))
  (import "mdash" "state_get_i64" (func $state_get (param i32 i32 i64) (result i64)))
  (import "mdash" "state_set_i64" (func $state_set (param i32 i32 i64) (result i32)))
  (import "mdash" "action_get_i64" (func $action_get (param i32 i32 i64) (result i64)))
  (import "mdash" "board_get" (func $board_get (param i32) (result i64)))
  (import "mdash" "board_set" (func $board_set (param i32 i64) (result i32)))
  (import "mdash" "reject" (func $reject (param i32 i32)))
  (import "mdash" "set_room_status" (func $set_room_status (param i32) (result i32)))

  (memory (export "memory") 1)
  (data (i32.const 0)   "turn")
  (data (i32.const 8)   "winner")
  (data (i32.const 16)  "moves")
  (data (i32.const 24)  "cell")
  (data (i32.const 32)  "Need exactly 2 players")
  (data (i32.const 64)  "Match already over")
  (data (i32.const 96)  "Not your turn")
  (data (i32.const 112) "Illegal cell move")

  (func $line_won (param $a i32) (param $b i32) (param $c i32) (param $mark i64) (result i32)
    (i32.and
      (i64.eq (call $board_get (local.get $a)) (local.get $mark))
      (i32.and
        (i64.eq (call $board_get (local.get $b)) (local.get $mark))
        (i64.eq (call $board_get (local.get $c)) (local.get $mark))))
  )

  (func (export "on_action") (result i32)
    (local $seat i32)
    (local $cell i32)
    (local $mark i64)
    (local $moves i64)
    (local $won i32)

    (if (i32.ne (call $member_count) (i32.const 2))
      (then (call $reject (i32.const 32) (i32.const 22)) (return (i32.const 1))))

    (if (i64.ne (call $state_get (i32.const 8) (i32.const 6) (i64.const 0)) (i64.const 0))
      (then (call $reject (i32.const 64) (i32.const 18)) (return (i32.const 1))))

    (local.set $seat (call $caller_seat))
    (if (i64.ne (call $state_get (i32.const 0) (i32.const 4) (i64.const 0)) (i64.extend_i32_s (local.get $seat)))
      (then (call $reject (i32.const 96) (i32.const 13)) (return (i32.const 1))))

    (local.set $cell (i32.wrap_i64 (call $action_get (i32.const 24) (i32.const 4) (i64.const -1))))
    (if (i32.or (i32.lt_s (local.get $cell) (i32.const 0)) (i32.ge_s (local.get $cell) (i32.const 9)))
      (then (call $reject (i32.const 112) (i32.const 17)) (return (i32.const 1))))

    (if (i64.gt_s (call $board_get (local.get $cell)) (i64.const 0))
      (then (call $reject (i32.const 112) (i32.const 17)) (return (i32.const 1))))

    (local.set $mark (i64.add (i64.extend_i32_s (local.get $seat)) (i64.const 1)))
    (drop (call $board_set (local.get $cell) (local.get $mark)))
    (local.set $moves (i64.add (call $state_get (i32.const 16) (i32.const 5) (i64.const 0)) (i64.const 1)))
    (drop (call $state_set (i32.const 16) (i32.const 5) (local.get $moves)))

    (local.set $won
      (i32.or
        (i32.or
          (i32.or (call $line_won (i32.const 0) (i32.const 1) (i32.const 2) (local.get $mark))
                  (call $line_won (i32.const 3) (i32.const 4) (i32.const 5) (local.get $mark)))
          (i32.or (call $line_won (i32.const 6) (i32.const 7) (i32.const 8) (local.get $mark))
                  (call $line_won (i32.const 0) (i32.const 3) (i32.const 6) (local.get $mark))))
        (i32.or
          (i32.or (call $line_won (i32.const 1) (i32.const 4) (i32.const 7) (local.get $mark))
                  (call $line_won (i32.const 2) (i32.const 5) (i32.const 8) (local.get $mark)))
          (i32.or (call $line_won (i32.const 0) (i32.const 4) (i32.const 8) (local.get $mark))
                  (call $line_won (i32.const 2) (i32.const 4) (i32.const 6) (local.get $mark))))))

    ;; A decided match closes its room so quick-match never seats anyone into it.
    (if (local.get $won)
      (then
        (drop (call $state_set (i32.const 8) (i32.const 6) (local.get $mark)))
        (drop (call $set_room_status (i32.const 2))))
      (else
        (if (i64.ge_s (local.get $moves) (i64.const 9))
          (then
            (drop (call $state_set (i32.const 8) (i32.const 6) (i64.const 3)))
            (drop (call $set_room_status (i32.const 2))))
          (else (drop (call $state_set (i32.const 0) (i32.const 4)
            (i64.sub (i64.const 1) (i64.extend_i32_s (local.get $seat)))))))))

    (i32.const 0)
  )
)"#;

pub const WAT_SEALED_RPS: &str = r#"(module
  ;; Sealed-Move Rock-Paper-Scissors (hidden information)
  ;; Each move is stored in state.secret (never sent to clients) and echoed to its
  ;; owner via state.private; both are revealed only once the second move locks in.
  ;; Moves: 1 = rock, 2 = paper, 3 = scissors. winner: 1 = seat 0, 2 = seat 1, 3 = draw.
  (import "mdash" "caller_seat" (func $caller_seat (result i32)))
  (import "mdash" "member_count" (func $member_count (result i32)))
  (import "mdash" "state_get_i64" (func $state_get (param i32 i32 i64) (result i64)))
  (import "mdash" "state_set_i64" (func $state_set (param i32 i32 i64) (result i32)))
  (import "mdash" "action_get_i64" (func $action_get (param i32 i32 i64) (result i64)))
  (import "mdash" "secret_get_i64" (func $secret_get (param i32 i32 i64) (result i64)))
  (import "mdash" "secret_set_i64" (func $secret_set (param i32 i32 i64) (result i32)))
  (import "mdash" "private_set_i64" (func $private_set (param i32 i32 i32 i64) (result i32)))
  (import "mdash" "reject" (func $reject (param i32 i32)))
  (import "mdash" "set_room_status" (func $set_room_status (param i32) (result i32)))

  (memory (export "memory") 1)
  (data (i32.const 0)   "m0m1")
  (data (i32.const 8)   "move")
  (data (i32.const 16)  "locked")
  (data (i32.const 24)  "winner")
  (data (i32.const 32)  "reveal0")
  (data (i32.const 40)  "reveal1")
  (data (i32.const 64)  "Need exactly 2 players")
  (data (i32.const 96)  "Match already over")
  (data (i32.const 128) "Move already locked in")
  (data (i32.const 160) "Move must be 1, 2, or 3")

  (func (export "on_action") (result i32)
    (local $seat i32)
    (local $move i64)
    (local $locked i64)
    (local $a i64)
    (local $b i64)

    (if (i32.ne (call $member_count) (i32.const 2))
      (then (call $reject (i32.const 64) (i32.const 22)) (return (i32.const 1))))
    (if (i64.ne (call $state_get (i32.const 24) (i32.const 6) (i64.const 0)) (i64.const 0))
      (then (call $reject (i32.const 96) (i32.const 18)) (return (i32.const 1))))

    (local.set $seat (call $caller_seat))
    (local.set $move (call $action_get (i32.const 8) (i32.const 4) (i64.const 0)))
    (if (i32.or (i64.lt_s (local.get $move) (i64.const 1)) (i64.gt_s (local.get $move) (i64.const 3)))
      (then (call $reject (i32.const 160) (i32.const 23)) (return (i32.const 1))))

    ;; Secret key "m0" lives at offset 0 and "m1" at offset 2.
    (if (i64.ne (call $secret_get (i32.mul (local.get $seat) (i32.const 2)) (i32.const 2) (i64.const 0)) (i64.const 0))
      (then (call $reject (i32.const 128) (i32.const 22)) (return (i32.const 1))))

    (drop (call $secret_set (i32.mul (local.get $seat) (i32.const 2)) (i32.const 2) (local.get $move)))
    (drop (call $private_set (local.get $seat) (i32.const 8) (i32.const 4) (local.get $move)))
    (local.set $locked (i64.add (call $state_get (i32.const 16) (i32.const 6) (i64.const 0)) (i64.const 1)))
    (drop (call $state_set (i32.const 16) (i32.const 6) (local.get $locked)))

    (if (i64.eq (local.get $locked) (i64.const 2))
      (then
        (local.set $a (call $secret_get (i32.const 0) (i32.const 2) (i64.const 0)))
        (local.set $b (call $secret_get (i32.const 2) (i32.const 2) (i64.const 0)))
        (drop (call $state_set (i32.const 32) (i32.const 7) (local.get $a)))
        (drop (call $state_set (i32.const 40) (i32.const 7) (local.get $b)))
        (drop (call $set_room_status (i32.const 2)))
        (if (i64.eq (local.get $a) (local.get $b))
          (then (drop (call $state_set (i32.const 24) (i32.const 6) (i64.const 3))))
          (else
            ;; a beats b exactly when (a - b) mod 3 == 1
            (if (i64.eq (i64.rem_u (i64.add (i64.sub (local.get $a) (local.get $b)) (i64.const 3)) (i64.const 3)) (i64.const 1))
              (then (drop (call $state_set (i32.const 24) (i32.const 6) (i64.const 1))))
              (else (drop (call $state_set (i32.const 24) (i32.const 6) (i64.const 2)))))))))

    (i32.const 0)
  )
)"#;

pub fn builtin_templates() -> Vec<WasmTemplate> {
    vec![
        WasmTemplate {
            id: "turn-duel",
            name: "Race to 21 — Turn-Alternating Duel",
            summary: "Enforces 2+ players, strict turn order, legal step bounds (1..3), and declares winner at 21.",
            suggested_mode: "duel",
            initial_state: json!({ "turn": 0, "total": 0, "moves": 0, "winner": 0 }),
            sample_action: json!({ "step": 3 }),
            wat: WAT_TURN_DUEL,
        },
        WasmTemplate {
            id: "tic-tac-toe",
            name: "Tic-Tac-Toe 3×3 Referee",
            summary: "Validates 2-player turn order, board bounds (0..8), empty-square checks, all 8 win lines, and draw detection; closes the room when the match is decided.",
            suggested_mode: "ttt",
            initial_state: json!({
                "turn": 0,
                "winner": 0,
                "moves": 0,
                "board": [0, 0, 0, 0, 0, 0, 0, 0, 0]
            }),
            sample_action: json!({ "cell": 4 }),
            wat: WAT_TIC_TAC_TOE,
        },
        WasmTemplate {
            id: "sealed-rps",
            name: "Sealed Rock-Paper-Scissors — Hidden Moves",
            summary: "Hidden information: moves sit in state.secret (never broadcast) and echo to their owner via state.private until both players lock in.",
            suggested_mode: "rps",
            initial_state: json!({ "locked": 0, "winner": 0 }),
            sample_action: json!({ "move": 2 }),
            wat: WAT_SEALED_RPS,
        },
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sim_ctx(seat: usize, state: Value, action: Value) -> ActionExecContext {
        let members = vec!["u0".to_string(), "u1".to_string()];
        ActionExecContext {
            room_code: "ABCD".into(),
            mode: "duel".into(),
            host_id: "u0".into(),
            caller_id: members[seat].clone(),
            caller_username: format!("p{seat}"),
            members,
            state_version: 1,
            current_state: state,
            action,
            seed: 42,
        }
    }

    #[test]
    fn sealed_rps_keeps_moves_secret_until_both_lock_in() {
        use crate::projection::project_state;

        let rt = WasmRuntime::new().unwrap();
        let module = rt.compile_and_validate(WAT_SEALED_RPS.as_bytes()).unwrap();

        let state = json!({ "locked": 0, "winner": 0 });
        let after_p0 = rt
            .run_module(&module, sim_ctx(0, state, json!({ "move": 2 })), 200_000)
            .unwrap()
            .next_state;
        assert_eq!(after_p0["secret"]["m0"], 2);
        assert_eq!(after_p0["private"]["u0"]["move"], 2);

        // The opponent's view carries neither the secret nor u0's private entry.
        let opp_view = project_state(&after_p0, "u1");
        assert_eq!(opp_view, json!({ "locked": 1, "winner": 0, "private": {} }));

        let relock = rt.run_module(
            &module,
            sim_ctx(0, after_p0.clone(), json!({ "move": 1 })),
            200_000,
        );
        assert!(
            matches!(relock, Err(WasmRunError::Rejected(msg, _, _)) if msg == "Move already locked in")
        );

        // Paper (seat 0) beats rock (seat 1).
        let verdict = rt
            .run_module(&module, sim_ctx(1, after_p0, json!({ "move": 1 })), 200_000)
            .unwrap();
        assert_eq!(verdict.next_status.as_deref(), Some("closed"));
        let done = verdict.next_state;
        assert_eq!(done["winner"], 1);
        assert_eq!(done["reveal0"], 2);
        assert_eq!(done["reveal1"], 1);
    }

    #[test]
    #[ignore = "benchmark: cargo test --release --lib -- --ignored bench_ --nocapture"]
    fn bench_referee_action_throughput() {
        let rt = WasmRuntime::new().unwrap();
        let module = rt.compile_and_validate(WAT_TIC_TAC_TOE.as_bytes()).unwrap();
        let state = json!({ "turn": 0, "winner": 0, "moves": 0, "board": [0,0,0,0,0,0,0,0,0] });
        let ctx = sim_ctx(0, state, json!({ "cell": 4 }));
        for _ in 0..200 {
            rt.run_module(&module, ctx.clone(), 1_000_000).unwrap();
        }
        let iters = 5_000;
        let started = Instant::now();
        for _ in 0..iters {
            rt.run_module(&module, ctx.clone(), 1_000_000).unwrap();
        }
        let per = started.elapsed().as_nanos() as f64 / iters as f64 / 1000.0;
        println!(
            "BENCH referee tic-tac-toe action: {per:.1} µs/op ({:.0} ops/s/core)",
            1e6 / per
        );
    }

    #[test]
    fn random_u32_is_reproducible_for_a_given_seed() {
        let rt = WasmRuntime::new().unwrap();
        let dice = r#"(module
          (import "mdash" "random_u32" (func $rand (result i32)))
          (import "mdash" "state_set_i64" (func $state_set (param i32 i32 i64) (result i32)))
          (memory (export "memory") 1)
          (data (i32.const 0) "roll")
          (func (export "on_action") (result i32)
            (drop (call $state_set (i32.const 0) (i32.const 4)
              (i64.extend_i32_u (call $rand))))
            (i32.const 0)
          )
        )"#;
        let module = rt.compile_and_validate(dice.as_bytes()).unwrap();
        let mut ctx = sim_ctx(0, json!({}), json!({}));
        let first = rt
            .run_module(&module, ctx.clone(), 50_000)
            .unwrap()
            .next_state;
        let again = rt
            .run_module(&module, ctx.clone(), 50_000)
            .unwrap()
            .next_state;
        assert_eq!(first, again);

        ctx.seed = 7;
        let other = rt
            .run_module(&module, ctx.clone(), 50_000)
            .unwrap()
            .next_state;
        assert_ne!(first, other);
    }

    #[test]
    fn tic_tac_toe_wat_enforces_turns_occupancy_and_winner() {
        let rt = WasmRuntime::new().unwrap();
        let module = rt.compile_and_validate(WAT_TIC_TAC_TOE.as_bytes()).unwrap();

        let mut state = json!({ "turn": 0, "winner": 0, "moves": 0, "board": [0,0,0,0,0,0,0,0,0] });

        // Wrong player (seat 1 on turn 0) is rejected.
        let wrong_turn = rt.run_module(
            &module,
            sim_ctx(1, state.clone(), json!({ "cell": 0 })),
            200_000,
        );
        assert!(
            matches!(wrong_turn, Err(WasmRunError::Rejected(msg, _, _)) if msg == "Not your turn")
        );

        // Play out X winning on top row: X->0, O->3, X->1, O->4, X->2
        let mut status = None;
        for (seat, cell) in [(0, 0), (1, 3), (0, 1), (1, 4), (0, 2)] {
            let v = rt
                .run_module(
                    &module,
                    sim_ctx(seat, state, json!({ "cell": cell })),
                    200_000,
                )
                .unwrap();
            state = v.next_state;
            status = v.next_status;
        }
        assert_eq!(state["winner"], 1);
        assert_eq!(
            status.as_deref(),
            Some("closed"),
            "a decided match closes its room"
        );
        assert_eq!(state["moves"], 5);

        // Further moves after winner is set are rejected.
        let after_win = rt.run_module(&module, sim_ctx(1, state, json!({ "cell": 8 })), 200_000);
        assert!(
            matches!(after_win, Err(WasmRunError::Rejected(msg, _, _)) if msg == "Match already over")
        );
    }

    #[test]
    fn infinite_loop_traps_cleanly_on_fuel_budget() {
        let rt = WasmRuntime::new().unwrap();
        let bomb = r#"(module
          (func (export "on_action") (result i32)
            (loop $spin (br $spin))
            (i32.const 0)
          )
        )"#;
        let module = rt.compile_and_validate(bomb.as_bytes()).unwrap();
        let res = rt.run_module(&module, sim_ctx(0, json!({}), json!({})), 10_000);
        assert!(matches!(res, Err(WasmRunError::FuelExhausted(_, _))));
    }

    #[test]
    fn oversized_memory_growth_is_blocked_by_store_limits() {
        let rt = WasmRuntime::new().unwrap();
        // 64 pages = 4 MB > 2 MB StoreLimits ceiling -> memory.grow returns -1
        let mem_probe = r#"(module
          (memory (export "memory") 1)
          (func (export "on_action") (result i32)
            (if (i32.eq (memory.grow (i32.const 64)) (i32.const -1))
              (then (return (i32.const 7))))
            (i32.const 0)
          )
        )"#;
        let module = rt.compile_and_validate(mem_probe.as_bytes()).unwrap();
        let res = rt.run_module(&module, sim_ctx(0, json!({}), json!({})), 50_000);
        assert!(matches!(res, Err(WasmRunError::Rejected(msg, _, _)) if msg.contains("code 7")));
    }

    #[test]
    fn raw_json_buffer_abi_reads_input_and_sets_output() {
        let rt = WasmRuntime::new().unwrap();
        let raw_json_wat = r#"(module
          (import "mdash" "input_len" (func $input_len (result i32)))
          (import "mdash" "read_input" (func $read_input (param i32) (result i32)))
          (import "mdash" "set_output" (func $set_output (param i32 i32) (result i32)))
          (memory (export "memory") 1)
          (data (i32.const 1024) "{\"state\":{\"custom\":42},\"status\":\"playing\"}")
          (func (export "on_action") (result i32)
            (if (i32.le_s (call $input_len) (i32.const 10))
              (then (return (i32.const 1))))
            (if (i32.lt_s (call $read_input (i32.const 0)) (i32.const 0))
              (then (return (i32.const 2))))
            (call $set_output (i32.const 1024) (i32.const 42))
          )
        )"#;
        let module = rt.compile_and_validate(raw_json_wat.as_bytes()).unwrap();
        let verdict = rt
            .run_module(&module, sim_ctx(0, json!({}), json!({ "ping": 1 })), 50_000)
            .unwrap();
        assert_eq!(verdict.next_state, json!({ "custom": 42 }));
        assert_eq!(verdict.next_status.as_deref(), Some("playing"));
    }

    #[test]
    fn input_snapshot_is_pre_action_state_even_after_writes() {
        let rt = WasmRuntime::new().unwrap();
        // Writes first, then echoes the raw input back as the whole next state.
        let wat = r#"(module
          (import "mdash" "state_set_i64" (func $state_set (param i32 i32 i64) (result i32)))
          (import "mdash" "input_len" (func $input_len (result i32)))
          (import "mdash" "read_input" (func $read_input (param i32) (result i32)))
          (import "mdash" "set_output" (func $set_output (param i32 i32) (result i32)))
          (memory (export "memory") 1)
          (data (i32.const 0) "x")
          (func (export "on_action") (result i32)
            (drop (call $state_set (i32.const 0) (i32.const 1) (i64.const 5)))
            (drop (call $read_input (i32.const 64)))
            (drop (call $set_output (i32.const 64) (call $input_len)))
            (i32.const 0)
          )
        )"#;
        let module = rt.compile_and_validate(wat.as_bytes()).unwrap();
        let echoed = rt
            .run_module(&module, sim_ctx(0, json!({ "orig": 1 }), json!({})), 50_000)
            .unwrap()
            .next_state;
        assert_eq!(echoed["state"], json!({ "orig": 1 }));
        assert_eq!(echoed["callerSeat"], 0);
    }

    #[test]
    fn unknown_host_imports_are_rejected_at_upload() {
        let rt = WasmRuntime::new().unwrap();
        let wat = r#"(module
          (import "mdash" "open_socket" (func (result i32)))
          (func (export "on_action") (result i32) (i32.const 0))
        )"#;
        assert!(rt.compile_and_validate(wat.as_bytes()).is_err());
    }
}
