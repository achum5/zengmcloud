import { seatId } from "../../../common/leagueServer.ts";

// A key as the league's server knows it (server/key.ts).
export const hashOf = async (key: string) => {
	const hash = await crypto.subtle.digest(
		"SHA-256",
		new TextEncoder().encode(key),
	);
	return [...new Uint8Array(hash)]
		.map((byte) => byte.toString(16).padStart(2, "0"))
		.join("");
};

// And as much of it as everybody in the room is told, where it is a team's.
export const seatOf = async (teamKey: string | undefined) =>
	teamKey === undefined ? undefined : seatId(await hashOf(teamKey));
