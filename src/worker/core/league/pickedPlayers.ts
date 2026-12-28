// THE PLAYERS PICKED ON IMPORT PLAYERS: the page has a list of the file's
// players (common/playerList.ts), not the players themselves, so the ones
// picked are read from the file here, and nothing else of it is kept.

import type { Conditions } from "../../../common/types.ts";
import { g, helpers, toUIWithoutWaiting } from "../../util/index.ts";
import { leagueFileRows } from "./leagueFileRows.ts";
import { leagueFileStream } from "./leagueFileStream.ts";

export type PlayersFile = {
	file: Blob;
	// Whose progress it is, as local.leagueCreationPercent has it.
	progressID: string;
};

// How each is to come in, and the player himself (`p`) or which one of the
// file's he is.
export type PickedPlayer = {
	contractAmount: string;
	contractExp: string;
	draftYear: string;
	season: number;
	seasonOffset: number;
	tid: number;
} & ({ p: any } | { index: number });

// What a player of a league always has and one in a hand-made roster file may
// not: a first and a last name, seasons for his ratings, a draft. (When a new
// league is made from such a file, augmentPartialPlayer does this.)
export const fillInFilePlayer = (p: any, startingSeason: number) => {
	if (
		p.name !== undefined &&
		(p.firstName === undefined || p.lastName === undefined)
	) {
		const [firstName, ...lastNames] = p.name.split(" ");
		p.firstName = firstName;
		p.lastName = lastNames.join(" ");
		delete p.name;
	}
	for (const row of p.ratings) {
		row.season ??= startingSeason;
	}
	p.draft ??= { year: p.born.year + 19 };
	return p;
};

const readPlayers = async (
	{ file, progressID }: PlayersFile,
	indexes: Set<number>,
	conditions: Conditions,
) => {
	const found = new Map<number, any>();
	let index = 0;
	let startingSeason = g.get("season");
	try {
		const stream = await leagueFileStream(file, progressID, conditions);
		for await (const rows of leagueFileRows(stream, {
			keysToRead: (key) => key === "players",
		})) {
			for (const { key, value } of rows) {
				if (key === "startingSeason") {
					startingSeason = value;
				} else if (key === "players") {
					if (indexes.has(index)) {
						found.set(index, fillInFilePlayer(value, startingSeason));
					}
					index += 1;
				}
			}
			if (found.size === indexes.size) {
				break;
			}
		}
	} finally {
		toUIWithoutWaiting(
			"updateLocal",
			[{ leagueCreationPercent: undefined }],
			conditions,
		);
	}
	return found;
};

export const withPickedPlayers = async <T extends object>(
	{
		from,
		players,
		...param
	}: T & { from?: PlayersFile; players: PickedPlayer[] },
	conditions: Conditions,
) => {
	const inFile = from
		? await readPlayers(
				from,
				new Set(players.flatMap((x) => ("index" in x ? x.index : []))),
				conditions,
			)
		: undefined;

	const used = new Set<unknown>();
	return {
		...param,
		players: players.map((picked) => {
			let p;
			if ("p" in picked) {
				p = picked.p;
			} else {
				p = inFile?.get(picked.index);
				if (!p) {
					throw new Error("The file has changed since it was opened.");
				}
			}

			// (The same one twice: importing him changes him.)
			if (used.has(p)) {
				p = helpers.deepCopy(p);
			}
			used.add(p);

			return { ...picked, p };
		}),
	};
};
