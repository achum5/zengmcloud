import { compileStaged, type StageInput } from "./director.ts";
import { withFilmAsked } from "./film/load.ts";
import { withNetsAsked } from "./learned/load.ts";
import { withMovesAsked } from "./moves/stage.ts";
import { withSpots } from "./shotSpots.ts";

// A PART STAGED WHOLE, all it is staged with loaded first: in a builder (see
// court/stage.ts), or on the page where no worker is to be had.
export const compileWhole = withNetsAsked(
	withFilmAsked(
		withMovesAsked((input: StageInput) => withSpots(compileStaged(input))),
	),
);
