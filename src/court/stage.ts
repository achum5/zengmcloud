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
	openedPlays,
	type SealedPlays,
	sealedPlays,
	type StageInput,
} from "../ui/views/LiveGame/court3d/director.ts";
import type { Told } from "../ui/views/LiveGame/court3d/stageCourt.ts";
import { farmHand } from "../ui/views/LiveGame/court3d/farm.ts";
import { withSpots } from "../ui/views/LiveGame/court3d/shotSpots.ts";
import { withMovesAsked } from "../ui/views/LiveGame/court3d/moves/stage.ts";
import { serveStaging } from "../ui/views/LiveGame/court3d/stager.ts";
import {
	startsForPage,
	startsOf,
} from "../ui/views/LiveGame/court3d/starts.ts";
import { tidyAsItGoes } from "../ui/views/LiveGame/court3d/stagingTick.ts";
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

// (Listening from here on: see index.ts.)
export const serve = () => {
	serveStaging(
		withNetsAsked(
			withMovesAsked((input: StageInput) => {
				tidyAsItGoes(input.tidy === true);
				return withSpots(compileStaged(input));
			}),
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
			ready: ({ learned }: Pick<StageInput, "learned">) =>
				learned && !netsNow() ? loadNets() : undefined,
			lines: (input) => (input.moves ? undefined : compileLines(input)),
			heard,
			plays: (input, followed, send: (plays: SealedPlays) => void) => {
				compilePlays({ ...input, followed }, (plays) => {
					send(sealedPlays(plays));
				});
			},
			bodies: (plays) => withSpots(compileBodies(openedPlays(plays))),
			handed: {
				lines: ({ at }) => [at.bytes],
				plays: ({ sealed, handOn }) =>
					handOn ? [sealed, handOn.bytes] : [sealed],
			},
		},
	);
};
