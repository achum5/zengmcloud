// THE 3D COURT STAGED OFF THE PAGE (this worker staging - see index.ts). A whole game takes the director seconds
// to stage (see director.ts) - longer on a phone - and staged on the page's
// own thread nothing on the page moves while it is. So it is staged here, in
// a worker of its own (see stageCourt.ts), a part of the game at a time (see
// parts.ts). Other instances of it make the players' new pictures for the
// page as the game is shown (see farm.ts).
import {
	compileLaid,
	compilePlayed,
	compileStaged,
	type StageInput,
} from "../ui/views/LiveGame/court3d/director.ts";
import type { Told } from "../ui/views/LiveGame/court3d/stageCourt.ts";
import type { ToHand } from "../ui/views/LiveGame/court3d/farm.ts";
import { withSpots } from "../ui/views/LiveGame/court3d/shotSpots.ts";
import { withMovesAsked } from "../ui/views/LiveGame/court3d/moves/stage.ts";
import { serveStaging } from "../ui/views/LiveGame/court3d/stager.ts";
import {
	startsForPage,
	startsOf,
} from "../ui/views/LiveGame/court3d/starts.ts";
import { packedForPage } from "../ui/views/LiveGame/court3d/runs.ts";
import {
	type Rehearse,
	rehearsal,
} from "../ui/views/LiveGame/court3d/rehearsal.ts";
import {
	loadNets,
	netsNow,
	withNetsAsked,
} from "../ui/views/LiveGame/court3d/learned/load.ts";
import {
	filmIn,
	loadFilm,
	withFilmAsked,
} from "../ui/views/LiveGame/court3d/film/load.ts";

// (The game a part is of, its play-by-play and its men, told once and kept:
// see stageCourt.ts's toldOf.)
let heardOf: Pick<StageInput, "events" | "players"> | undefined;
const heard = (told: Told): StageInput => {
	const { events, players, ...rest } = told;
	if (events && players) {
		heardOf = { events, players };
	}
	return { ...rest, ...heardOf! };
};

// (Rough, none of what it needs loaded for the rest of it: see director.ts's
// ROUGH.)
const whole = withNetsAsked(
	withFilmAsked(
		withMovesAsked((input: StageInput) => withSpots(compileStaged(input))),
	),
);
const compiled = (input: StageInput) =>
	input.rough ? withSpots(compileStaged(input)) : whole(input);

// (The players' pictures' way of being made - their bodies, their kits and
// what draws them, 1 MB of script - loaded with the first of them asked of
// it, never by what only stages a game.)
let farming: ((job: ToHand) => void) | undefined;
let farm: Promise<void> | undefined;
const farmed = (job: ToHand) => {
	if (farming) {
		farming(job);
		return;
	}
	farm ??= import("../ui/views/LiveGame/court3d/farm.ts").then(
		({ farmHand }) => {
			farming = farmHand((msg, transfer) => {
				self.postMessage(msg, { transfer });
			});
		},
	);
	void farm.then(() => {
		farming!(job);
	});
};

// (Listening from here on: see index.ts.)
export const serve = () => {
	serveStaging(
		compiled,
		farmed,
		// (Each man's strides and the ball's print as each run and piece begins:
		// once the part is sent - see court3d/starts.ts.)
		(tl, input) => (input.unstrided ? undefined : startsOf(tl)),
		// (Each man's runs packed, and they and his strides handed over to the
		// page, not copied - see court3d/runs.ts.)
		{ timeline: packedForPage, after: startsForPage },
		// (Gone through while the game is on its way: see REHEARSED. The learned
		// engine's weights got in first, where its plays are made here, and the
		// film its men go by, if they do.)
		async (as: Rehearse, shared) => {
			if (as.learned && !shared) {
				await Promise.all([loadNets(), as.film && loadFilm()]);
			}
			return rehearsal(as, shared);
		},
		// (Two at it, a part laid out here, played out there: see
		// court3d/stager.ts HALVES.)
		{
			ready: ({ learned, film }: Pick<StageInput, "learned" | "film">) =>
				learned && !(netsNow() && (filmIn() || !film))
					? Promise.all([loadNets(), film && loadFilm()])
					: undefined,
			laid: (input) =>
				input.moves || input.rough ? undefined : compileLaid(input),
			heard,
			played: (input, laid) => withSpots(compilePlayed(input, laid)),
			handed: ({ sealed }) => [sealed],
		},
	);
};
