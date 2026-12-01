// XP for every game, with no game code: players earn it when a rules game
// ends (winners earn more) and when they beat their best on a leaderboard.
// It lands on their player card, so the drop-in profile chip shows the new
// level live, and a retried event never pays twice.
export const on = ["room.end", "board.best"];

const PLAYED = 10;
const WON = 25;
const NEW_BEST = 5;

export default async function ({ event, players, log }) {
  if (event.type === "board.best") {
    const card = await players.addXp(event.userId, NEW_BEST);
    log(`${event.displayName} beat their best on ${event.board}:`, card.xp, "XP");
    return card;
  }
  // room.end: MongoDB decided the winners, so they can't be faked.
  const paid = [];
  for (const uid of event.players) {
    const won = event.winners.includes(uid);
    const card = await players.addXp(uid, won ? WON : PLAYED);
    if (card.leveledUp) log(uid, "reached level", card.level);
    paid.push(card);
  }
  log(event.room.rules, event.room.code, `${paid.length} players,`, `${event.winners.length} won`);
  return paid;
}
