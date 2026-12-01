// Shop: spend coins on an item, atomically. Pair it with dailyReward.
// In the game: const wallet = await mDash.fn("buyItem", { item: "sword" });
const PRICES = { potion: 5, shield: 20, sword: 30 };

export default async function ({ user, args, db }) {
  const item = String(args?.item ?? "");
  const price = PRICES[item];
  if (!price) throw new Error(`Unknown item. The shop sells: ${Object.keys(PRICES).join(", ")}`);
  // Only matches a wallet that can afford it, so coins can never go negative.
  const wallet = await db.collection("wallets").findOneAndUpdate(
    { _id: user.id, coins: { $gte: price } },
    { $inc: { coins: -price, [`items.${item}`]: 1 } },
  );
  if (!wallet) {
    const e = new Error(`Not enough coins: ${item} costs ${price}`);
    e.code = "insufficient_funds";
    throw e;
  }
  return { coins: wallet.coins, items: wallet.items };
}
