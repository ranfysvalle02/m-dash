// Trivia where the answer never reaches the page. The AI writes the question on
// the server (with a built-in fallback when AI is off or over quota), the answer
// is stored in this game's data, and only the question goes to the player.
// Ask:    const q = await mDash.fn("trivia");                   → { id, question, options }
// Answer: const r = await mDash.fn("trivia", { id, pick: 2 });  → { correct, answer, score }
const FALLBACK = [
  { question: "Which planet has the most moons?", options: ["Earth", "Mars", "Saturn", "Venus"], answer: 2 },
  { question: "What is the largest ocean on Earth?", options: ["Atlantic", "Pacific", "Indian", "Arctic"], answer: 1 },
  { question: "How many sides does a hexagon have?", options: ["5", "6", "7", "8"], answer: 1 },
  { question: "Which animal is the fastest on land?", options: ["Lion", "Horse", "Cheetah", "Greyhound"], answer: 2 },
];

const SCHEMA = {
  type: "object",
  properties: {
    question: { type: "string" },
    options: { type: "array", items: { type: "string" } },
    answer: { type: "integer" },
  },
  required: ["question", "options", "answer"],
};

export default async function ({ user, args, db, ai, log }) {
  const open = db.collection("trivia");

  if (args?.id) {
    const q = await open.findOne({ _id: String(args.id), for: user.id });
    // Deleting is the claim: of two answers sent at once, only one deletes it.
    const { deletedCount } = q ? await open.deleteOne({ _id: q._id, for: user.id }) : { deletedCount: 0 };
    if (!deletedCount) throw new Error("That question was already answered, or isn't yours");
    const correct = Number(args.pick) === q.answer;
    const me = await db.collection("players").findOneAndUpdate(
      { _id: user.id },
      { $inc: { score: correct ? 1 : 0, answered: 1 } },
      { upsert: true },
    );
    return { correct, answer: q.answer, score: me.score };
  }

  let q = null;
  try {
    const { json } = await ai.ask("One fun multiple-choice trivia question with exactly four options. answer is the index (0-3) of the correct option.", {
      system: "You are a friendly quizmaster for a casual party game.",
      schema: SCHEMA,
      temperature: 1,
    });
    const ok = typeof json?.question === "string" && Array.isArray(json.options) && json.options.length === 4
      && Number.isInteger(json.answer) && json.answer >= 0 && json.answer < 4;
    if (ok) q = json;
    else log("AI reply didn't fit the schema; using a built-in question");
  } catch (err) {
    log("AI unavailable, using a built-in question:", err.code);
  }
  q ??= FALLBACK[Math.floor(Math.random() * FALLBACK.length)];

  // One open question per player, so unanswered ones don't pile up.
  await open.deleteMany({ for: user.id });
  const { insertedId } = await open.insertOne({ for: user.id, question: q.question, options: q.options, answer: q.answer });
  return { id: insertedId, question: q.question, options: q.options };
}
