// Result validation: checks a run before it reaches the leaderboard.
// Configure the board with writer: "server" so players can't post to it
// directly; this function is then the only way in.
// In the game: const { rank } = await mDash.fn("submitRun", { ms: 312 });
const BOARD = "reaction";

export default async function ({ user, args, db, boards, log }) {
  const ms = Number(args?.ms);
  if (!Number.isFinite(ms) || ms < 100 || ms > 5000) {
    throw new Error("That time doesn't look human");
  }
  // Remember each player's last 10 submissions; refuse more than 10 a minute.
  const now = Date.now();
  const me = await db.collection("runs").findOneAndUpdate(
    { _id: user.id },
    { $push: { at: { $each: [now], $slice: -10 } } },
    { upsert: true },
  );
  if (me.at.length >= 10 && now - me.at[0] < 60_000) {
    throw new Error("Slow down: at most 10 runs a minute");
  }
  log("accepted", user.username, ms);
  return boards.submit(BOARD, 1000 - ms, { meta: { ms } });
}
