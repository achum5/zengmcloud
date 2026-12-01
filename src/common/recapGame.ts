// A NIGHTLY RECAP'S GAME, KEPT WHOLE (see core/game/saveRecapReels.ts): a
// recap's plays are shown as they happened in the game - the period each is
// in staged just as the live game staged it (see stageCourt.ts) - and that
// takes the game's play-by-play from the tip, not only the recap's lines.
//
// Kept slim: what staging the game reads and nothing else. Every line, every
// sub, the points (the score), who started, the fouls - the rest of the box
// score's stats, three quarters of a game's play-by-play, left out. Each
// left out as a 0 in its place, not taken out: the lines stay where they
// were in the game (staging looks a number of lines either way of a play),
// and a 0 is passed over by everything that reads the play-by-play.
//
// Basketball's play-by-play only. Presentation only: it reads the game, it
// never touches the sim.

// The stats kept (see the director's trackScore and starting lineups, and
// the score bug's fouls).
const STATS_KEPT = new Set(["pts", "gs", "pf"]);

export const slimGame = (events: readonly any[]): any[] =>
	events.map((e) => {
		if (e?.type === "stat") {
			return STATS_KEPT.has(e.s) ? e : 0;
		}
		// (The box score at the tip is the game's own: only that it starts.)
		if (e?.type === "init") {
			return { type: "init" };
		}
		return e;
	});
