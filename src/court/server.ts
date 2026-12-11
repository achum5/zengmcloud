// THE 3D COURT STAGED ON A SERVER, ONCE FOR EVERY DEVICE (see
// functions/court.js, and court3d/tapes.ts for the page's side). The very
// staging the court worker does (see ./index.ts) - each part of a game, then
// its strides - by the same code, bundled for Node (see
// tools/build/courtEngine.ts): and since every staged number comes out the
// same in every JavaScript engine (see court3d/sameMath.ts), the same game
// to the bit a phone would have staged itself. Each sent as a tape (see
// court3d/tape.ts), as the worker sends the page its copy.
import {
	compileStaged,
	type StageInput,
} from "../ui/views/LiveGame/court3d/director.ts";
import { withSpots } from "../ui/views/LiveGame/court3d/shotSpots.ts";
import { withMovesAsked } from "../ui/views/LiveGame/court3d/moves/stage.ts";
import { startsOf } from "../ui/views/LiveGame/court3d/starts.ts";
import {
	setNets,
	withNetsAsked,
} from "../ui/views/LiveGame/court3d/learned/load.ts";
import { parseNets } from "../ui/views/LiveGame/court3d/learned/nets.ts";
import type { Staged } from "../ui/views/LiveGame/court3d/parts.ts";
import {
	packAsk,
	packTape,
	readAsk,
	tapeName,
	unpackTape,
} from "../ui/views/LiveGame/court3d/tape.ts";

export { packAsk, packTape, readAsk, tapeName, unpackTape };

// The learned engine's weights (public/img/possessions/engine.bin), as the
// page's worker fetches them.
export const useNets = (bytes: ArrayBuffer) => {
	setNets(parseNets(bytes));
};

// As the court worker stages it (see ./index.ts).
const compile = withNetsAsked(
	withMovesAsked((input: StageInput) => withSpots(compileStaged(input))),
);

// A PART STAGED: its tape handed to `staged` as soon as it is (and waited
// on), then its strides worked out, as the worker does them once it has
// sent the part (see stager.ts's serveStaging) - their tape the answer.
// (Staged from the part's own copy of its game, read off the asker's tape:
// nothing of one part's game left in the next.)
export const stagePart = async (
	game: Uint8Array,
	part: { from: number; to: number; last: boolean },
	staged: (tape: Uint8Array) => Promise<void>,
): Promise<Uint8Array> => {
	const input = unpackTape(game) as StageInput;
	if (!input || !Array.isArray(input.events) || !Array.isArray(input.players)) {
		throw new Error("court: not a game");
	}
	// (The lab's movement - tests only - is read off a library the page
	// fetches: not here.)
	if (input.moves) {
		throw new Error("court: no lab movement here");
	}
	if (part.to >= input.events.length) {
		throw new Error("court: no such part");
	}
	const tl: Staged = await compile({
		...input,
		part: { from: part.from, to: part.to },
		last: part.last,
	});
	await staged(packTape(tl));
	return packTape(startsOf(tl));
};
