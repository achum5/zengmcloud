import type { Authored } from "./authored.ts";
import { courtHears, type Heard, makeHeard } from "./courtEnd.ts";
import { type CourtFeed, makePlay, runCourtFrames } from "./courtFrames.ts";
import { type CourtGame, makeCourtGame } from "./courtGame.ts";
import { type CourtLooks, makeCourtLooks } from "./courtLooks.ts";
import type { PicCanvas } from "./canvases.ts";
import { type Follow, makeFollow } from "./follow.ts";
import { loadFinishes } from "./moves/finish.ts";
import type { CourtSays, End, PageSays } from "./wall.ts";

// THE COURT, WHEREVER IT RUNS: its end of the wall (see wall.ts) and what it
// has heard there, its clock, how the game looks on it (see courtLooks.ts),
// the game as it has it (see courtGame.ts), and its frames (see
// courtFrames.ts) - made the one way on the page's own thread and on one
// of its own (see courtThread.ts). Made as soon as the page has it (hearing
// whatever the page says from then on), and started - its looks, its game,
// then its frames, on the canvases it is given - once the page is laid out.

export type Court = {
	heard: Heard;
	looks: CourtLooks;
	game: CourtGame;
	// The frames on these canvases (today's, the card's), from where the
	// picture is (see resolution.ts cardPlace) - till stopped (the function
	// handed back). (`cardOnly`: off the page, the card a must - see
	// CourtFeed.)
	frames: (on: {
		canvas: { current: PicCanvas | null };
		gpuCanvas: { current: PicCanvas | null };
		place: { current: string };
		cardOnly?: boolean;
		ahead?: CourtFeed["ahead"];
	}) => () => void;
};

export const makeCourt = ({
	court,
	paused,
	skips,
	scene,
}: {
	court: End<CourtSays, PageSays>;
	// (The page's controls as the court starts: see makePlay.)
	paused: boolean;
	skips: number;
	// A scene of its own (see authored.ts): the page's closures, so only
	// ever a court on the page's own thread.
	scene: { current: Authored | undefined };
}): Court => {
	// (The finishes at the rim from film, drawn here: see moves/finish.ts.)
	loadFinishes().catch(() => undefined);
	const heard = makeHeard(court);
	const looks = makeCourtLooks({ court, scene });
	const play = { current: makePlay(paused, skips) };
	const follow: { current: Follow } = { current: makeFollow() };
	const game = makeCourtGame({
		court,
		heard,
		play,
		look: looks.look,
		scene,
		startDone: looks.startDone,
	});
	court.hear(courtHears({ court, heard, play, follow, game, looks }));
	return {
		heard,
		looks,
		game,
		frames: ({ canvas, gpuCanvas, place, cardOnly, ahead }) =>
			runCourtFrames({
				court,
				heard,
				play,
				game,
				follow,
				canvas,
				gpuCanvas,
				place,
				looks,
				cardOnly,
				ahead,
			}),
	};
};
