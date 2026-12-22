// THE 3D COURT STAGED OFF THE PAGE (this worker staging - see index.ts). A whole game takes the director seconds
// to stage (see director.ts) - longer on a phone - and staged on the page's
// own thread nothing on the page moves while it is. So it is staged here, in
// a worker of its own (see stageCourt.ts), a part of the game at a time (see
// parts.ts). Other instances of it make the players' new pictures for the
// page as the game is shown (see farm.ts).
import {
	compileBodies,
	compileLines,
	compilePlays,
	compileStaged,
	type Followed,
	type StagedPlays,
	type StageInput,
} from "../ui/views/LiveGame/court3d/director.ts";
import { farmHand } from "../ui/views/LiveGame/court3d/farm.ts";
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
	withNetsAsked,
} from "../ui/views/LiveGame/court3d/learned/load.ts";

// WHAT ONE OF TWO TELLS THE OTHER of a part (see court3d/stager.ts HALVES):
// its lines as it has gone through them - and the game they are of, its
// play-by-play and its men, only once: with every part of it, the other
// held it over again for each it was still to come to.
type Game = Pick<StageInput, "events" | "players">;
type Told = {
	input: Omit<StageInput, keyof Game | "goOn">;
	followed: Followed;
	game?: Game;
};
let toldOf: string | undefined;
const linesTold = (input: StageInput, first: boolean): Told | undefined => {
	const followed = input.moves ? undefined : compileLines(input);
	if (!followed) {
		return undefined;
	}
	const { events, players, goOn: _goOn, ...rest } = input;
	const had = !first && toldOf === followed.at.key;
	toldOf = followed.at.key;
	return {
		input: rest,
		followed,
		...(had ? {} : { game: { events, players } }),
	};
};
let heardOf: Game | undefined;
const linesHeard = (told: Told): Told => {
	heardOf = told.game ?? heardOf;
	return { ...told, game: heardOf! };
};

serveStaging(
	withNetsAsked(
		withMovesAsked((input: Parameters<typeof compileStaged>[0]) =>
			withSpots(compileStaged(input)),
		),
	),
	farmHand((msg, transfer) => {
		self.postMessage(msg, { transfer });
	}),
	// (Each man's strides and the ball's print as each run and piece begins:
	// once the part is sent - see court3d/starts.ts.)
	startsOf,
	// (Each man's runs packed, and they and his strides handed over to the
	// page, not copied - see court3d/runs.ts.)
	{ timeline: packedForPage, after: startsForPage },
	// (Gone through while the game is on its way: see REHEARSED. The learned
	// engine's weights got in first, where its plays are made here.)
	async (as: Rehearse, shared) => {
		if (as.learned && !shared) {
			await loadNets();
		}
		return rehearsal(as);
	},
	// (Two at it, a part's lines and its bodies here, its plays there: see
	// court3d/stager.ts HALVES.)
	{
		lines: linesTold,
		got: linesHeard,
		size: ({ input: { part } }) => (part ? part.to - part.from : 0),
		plays: ({ input, followed, game }, send: (plays: StagedPlays) => void) =>
			withNetsAsked((asked) => compilePlays({ ...asked, followed }, send))({
				...input,
				...game!,
			}),
		bodies: (plays) => withSpots(compileBodies(plays)),
		handed: {
			lines: ({ followed }) => [followed.at.bytes],
			plays: ({ handOn }) => (handOn ? [handOn.bytes] : []),
		},
	},
);
