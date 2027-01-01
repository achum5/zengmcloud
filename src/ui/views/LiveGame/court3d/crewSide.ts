import type { Side } from "./geometry.ts";
import { ASSISTANTS } from "./handshake.ts";

// Whose side one of them is on, heart and soul - a head coach, his
// assistants, the trainer (nobody else working a game: none).
export const sideWith = (pid: number): Side | undefined =>
	pid === -11 || pid === -97 || (pid <= -101 && pid > -101 - ASSISTANTS)
		? 0
		: pid === -12 ||
			  pid === -98 ||
			  (pid <= -101 - ASSISTANTS && pid > -101 - 2 * ASSISTANTS)
			? 1
			: undefined;
