// Daily reward: 50 coins, once per player per day.
// In the game: const { coins } = await mDash.fn("dailyReward");
export default async function ({ user, db }) {
  const today = new Date().toISOString().slice(0, 10);
  try {
    // One atomic write: matches only if today's reward hasn't been claimed.
    // A second claim matches nothing, the upsert collides on _id, and throws.
    const wallet = await db.collection("wallets").findOneAndUpdate(
      { _id: user.id, lastClaim: { $ne: today } },
      { $inc: { coins: 50 }, $set: { lastClaim: today } },
      { upsert: true },
    );
    return { coins: wallet.coins, claimed: 50 };
  } catch (err) {
    if (err.code === "duplicate_key") {
      const e = new Error("Already claimed today. Come back tomorrow!");
      e.code = "already_claimed";
      throw e;
    }
    throw err;
  }
}
