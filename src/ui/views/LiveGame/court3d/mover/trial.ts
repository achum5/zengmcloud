import { makeTrial } from "../trial.ts";
import { MOVER_KEY } from "./setting.ts";

// Its switch in Global Settings. (Not in setting.ts: a court's own thread
// reads that, and has no React.)
export const moverTrial = makeTrial(MOVER_KEY, undefined, true);
