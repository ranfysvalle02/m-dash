// Pays the winner of a finished Tic-Tac-Toe game (rules: "tic-tac-toe"),
// once. The room's state comes from MongoDB, so a player can't fake a win.
// In the game: await mDash.fn("payWinner", { code: room.code });
const PRIZE = 25;

export default async function ({ user, args, db, rooms, boards }) {
  const room = await rooms.get(args?.code);
  if (!room || room.rules !== "tic-tac-toe") throw new Error("No Tic-Tac-Toe room with that code");
  const seat = (room.rulesSeats || []).indexOf(user.id);
  if (seat < 0 || room.state.winner !== seat + 1) throw new Error("You didn't win that game");
  try {
    // The payout's _id is the game itself, so a second claim collides.
    await db.collection("payouts").insertOne({ _id: `${room.code}:${room.createdAt}`, to: user.id, prize: PRIZE });
  } catch (err) {
    if (err.code === "duplicate_key") throw new Error("Already paid for that game");
    throw err;
  }
  const wallet = await db.collection("wallets").findOneAndUpdate(
    { _id: user.id },
    { $inc: { coins: PRIZE } },
    { upsert: true },
  );
  await boards.submit("wins", 1);
  return { coins: wallet.coins, prize: PRIZE };
}
