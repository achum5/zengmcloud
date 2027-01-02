// THE COLLEGE GAMES' SECOND WORKER (see worker/core/collegeLevel/helper.ts):
// plays the college games it is sent, with the pro game engine and the
// college rules, while the game's own worker plays the pro day. Started by
// the page (ui/api startCollegeSim), which hands it a channel to the game's
// worker. Kept small: the sim and g, none of the rest of the worker.
import "../common/polyfills.ts";
import GameSim from "../worker/core/GameSim.basketball/realistic.ts";
import { serveCollegeSim } from "../worker/core/collegeLevel/simGame.ts";

self.addEventListener("message", (event: MessageEvent) => {
	const port = event.data?.port as MessagePort | undefined;
	if (port) {
		serveCollegeSim(port, GameSim, undefined, () => self.close());
	}
});
