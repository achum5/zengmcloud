import { env } from "../../util/env.ts";
import { getSyncEngine } from "./engineHolder.ts";

// Whether the league here is one shared with other GMs: on one of their
// devices, or on the league's own server.
export const inOnlineLeague = () =>
	env.onServer === true || getSyncEngine() !== undefined;
