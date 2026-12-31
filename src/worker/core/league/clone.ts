import type { IDBPDatabase } from "@dumbmatter/idb";
import { connectLeague, idb } from "../../db/index.ts";
import type { LeagueDBStoreNames } from "../../db/connectLeague.ts";
import { aboutDatabase, noteDatabase } from "../../db/leagueDatabase.ts";
import { rowsAsKept } from "../../db/packedStores.ts";
import { importRowWeight } from "./importBuffer.ts";
import { makeLeague } from "./unfinishedLeagues.ts";

// How many records are held at once: small ones, that is (a saved replay
// counts for thousands).
const BATCH_WEIGHT = 1000;

// IDB doesn't play nice with streams, so not worth it to use real streams
const makeDBStream = (db: IDBPDatabase<any>, store: LeagueDBStoreNames) => {
	let prevKey: IDBValidKey | undefined;

	return {
		async pull() {
			const range =
				prevKey !== undefined
					? IDBKeyRange.lowerBound(prevKey, true)
					: undefined;

			let weight = 0;

			const records = [];
			let done = false;

			let cursor = await db.transaction(store).store.openCursor(range);
			while (cursor) {
				records.push(cursor.value);
				prevKey = cursor.key;
				weight += importRowWeight(store, cursor.value);

				if (weight < BATCH_WEIGHT) {
					cursor = await cursor.continue();
				} else {
					break;
				}
			}

			if (!cursor) {
				done = true;
			}

			return {
				done,
				records,
			};
		},
	};
};

export const getCloneName = (nameOld: string, namesOld: string[]) => {
	const matches = nameOld.match(
		/^(?<root>.*?)( \(clone( (?<number>\d+))?\))?$/,
	);

	const root = matches?.groups?.root;
	if (root === undefined) {
		return `${nameOld} (clone)`;
	}

	const numberString = matches?.groups?.number;
	let number =
		numberString !== undefined ? Number.parseInt(numberString) + 1 : 1;

	while (true) {
		const name = `${root} (clone${number > 1 ? ` ${number}` : ""})`;

		if (namesOld.every((name2) => name !== name2)) {
			return name;
		}

		number += 1;
	}
};

// The stores copied over: everything - or, without box scores, all but the
// box scores and the saved replays, recap plays and stories that go with them (as
// Delete Old Data clears them).
const BOX_SCORE_STORES = new Set([
	"games",
	"liveGamePlayByPlay",
	"recapReels",
	"gameStories",
]);
export const storesToClone = <T extends string>(
	stores: Iterable<T>,
	boxScores: boolean,
): T[] =>
	[...stores].filter((store) => boxScores || !BOX_SCORE_STORES.has(store));

const clone = async (lidOld: number, { boxScores = true } = {}) => {
	const leagueOld = await idb.meta.get("leagues", lidOld);
	if (!leagueOld) {
		throw new Error("League not found");
	}

	const namesOld = (await idb.meta.getAll("leagues")).map(
		(league) => league.name,
	);
	const name = getCloneName(leagueOld.name, namesOld);

	await makeLeague(async (lid) => {
		// (Rows as they are kept: what's packed stays packed.)
		const dbOld = rowsAsKept(await connectLeague(lidOld));
		let dbNew;
		try {
			dbNew = rowsAsKept(await connectLeague(lid));

			for (const store of storesToClone(dbOld.objectStoreNames, boxScores)) {
				const dbStream = makeDBStream(dbOld, store);

				while (true) {
					const { done, records } = await dbStream.pull();

					const tx = dbNew.transaction(store, "readwrite");
					for (const record of records) {
						tx.store.put(record);
					}

					await tx.done;

					if (done) {
						break;
					}
				}
			}
		} finally {
			dbOld.close();
			dbNew?.close();
		}
		const { replaysThrough, replaysBefore, gamesThrough } =
			await aboutDatabase(lidOld);
		await noteDatabase(lid, { replaysThrough, replaysBefore, gamesThrough });

		await idb.meta.add("leagues", {
			lid,
			name,
			tid: leagueOld.tid,
			phaseText: leagueOld.phaseText,
			teamName: leagueOld.teamName,
			teamRegion: leagueOld.teamRegion,
			difficulty: leagueOld.difficulty,
			startingSeason: leagueOld.startingSeason,
			season: leagueOld.season,
			imgURL: leagueOld.imgURL,
			schoolName: leagueOld.schoolName,
			schoolRegion: leagueOld.schoolRegion,
			schoolImgURL: leagueOld.schoolImgURL,
			created: new Date(),
			lastPlayed: new Date(),
		});
	});

	return name;
};

export default clone;
