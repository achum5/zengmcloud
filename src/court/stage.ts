// THE 3D COURT STAGED OFF THE PAGE (this worker staging - see index.ts). A whole game takes the director seconds
// to stage (see director.ts) - longer on a phone - and staged on the page's
// own thread nothing on the page moves while it is. So it is staged here, in
// a worker of its own (see stageCourt.ts), a part of the game at a time (see
// parts.ts). Other instances of it make the players' new pictures for the
// page as the game is shown (see farm.ts).
import { compileStaged } from "../ui/views/LiveGame/court3d/director.ts";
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
	// (Gone through while the game is on its way: see REHEARSED.)
	async (as: Rehearse) => {
		if (as.learned) {
			await loadNets();
		}
		return rehearsal(as);
	},
);
