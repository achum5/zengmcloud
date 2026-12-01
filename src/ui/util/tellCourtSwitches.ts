import { courtSwitchesHere } from "../views/LiveGame/court3d/switches.ts";
import { toWorker } from "./toWorker.ts";

// This device's 3D switches, told to the worker to keep with each game it
// sims (see court3d/switches.ts).
export const tellCourtSwitches = () => {
	toWorker("main", "setCourtSwitches", courtSwitchesHere()).catch(() => {
		// (Kept with no game, then: each device stages it its own way.)
	});
};
