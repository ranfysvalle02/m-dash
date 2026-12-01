// Pays the winners of every finished rules game (Tic-Tac-Toe, Sealed RPS, a
// settled Blackjack round, …). It runs on its own when MongoDB ends the game,
// so no player calls it and nobody can claim a win they didn't get.
export const on = "room.end";
const PRIZE = 25;

export default async function ({ event, db, boards }) {
  const paid = [];
  for (const uid of event.winners) {
    try {
      // event.id is unique per game end, so a retried event can't pay twice.
      await db.collection("payouts").insertOne({ _id: `${event.id}:${uid}`, to: uid, prize: PRIZE });
    } catch (err) {
      if (err.code === "duplicate_key") continue;
      throw err;
    }
    await db.collection("wallets").updateOne({ _id: uid }, { $inc: { coins: PRIZE } }, { upsert: true });
    await boards.submit("wins", 1, { for: uid });
    paid.push(uid);
  }
  return { paid, prize: PRIZE };
}
