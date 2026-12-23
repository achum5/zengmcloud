import {
	applyPatch,
	applyPaths,
	deepEqual,
	type FieldPath,
	PatchMismatchError,
	type PatchSet,
} from "../fieldPaths.ts";
import type { SyncChange } from "../changeset.ts";
import type { ChangesetEntry } from "../types.ts";

// A MOVE THE ROOM GOT AHEAD OF.
//
// Two GMs sign the same free agent in the same second. Both devices make the
// signing, both GMs are told yes, and one of the two goes up first. The other
// used to go up on top of it, as any edit does: he changed teams, and the GM who
// had him first had been told yes for nothing. With a trade it was worse. The
// player who had just gone elsewhere came along, or the ones given up for him
// left and he didn't: half a trade, in everybody's league.
//
// An edit is laid over what got in before it because it still means the same
// thing there: a lineup is a lineup. A move is not like that. It gives away and
// takes players and picks as they were when it was made, and if one of them
// belongs to somebody else by the time it is the room's turn to have it, there
// is no such move any more. So it is taken back, all of it - every record it
// wrote goes back to what the room has - and the GM is told who has him now.
// Whatever this device did after it that still makes sense stays.
//
// For that, a waiting move keeps each record as it was before it
// (ChangesetEntry.before), brought up to date as versions land underneath.

type PendingEntry = Omit<ChangesetEntry, "seq">;
type Row = Record<string, any> | null;

export const recordKey = (store: unknown, id: unknown) =>
	`${String(store)}:${String(id)}`;

const OWNED_STORES = new Set(["players", "draftPicks"]);
const isOwned = (change: SyncChange) => OWNED_STORES.has(String(change.store));

const ownerOf = (row: Row | undefined): number | undefined => row?.tid;

// Whether a change gives a player or a pick to somebody, takes him from
// somebody, or signs him: what can't stand on somebody else's.
const moves = (change: SyncChange, before: Row | undefined): boolean => {
	if (!isOwned(change) || !before) {
		return false;
	}
	if (change.type === "delete") {
		return true;
	}
	return (
		ownerOf(change.value) !== ownerOf(before) ||
		!deepEqual(change.value.contract, before.contract)
	);
};

export const isMove = (
	changes: SyncChange[],
	before: Record<string, unknown>,
): boolean =>
	changes.some((change) =>
		moves(change, before[recordKey(change.store, change.id)] as Row),
	);

// A record of the room's with a version's change laid on it.
export const inRoomAfter = (
	had: Row,
	change: SyncChange,
	{ patch, advance }: { patch: PatchSet[] | undefined; advance: boolean },
): Row => {
	if (change.type === "delete") {
		return null;
	}
	if (had && patch) {
		try {
			return applyPatch(had, patch);
		} catch (error) {
			if (!(error instanceof PatchMismatchError)) {
				throw error;
			}
			return applyPatch(had, patch, { loose: true });
		}
	}
	if (had && change.paths && !advance) {
		return applyPaths(had, change.value, change.paths);
	}
	return change.value;
};

// What the room has of every record a waiting move keeps: as it was before the
// first of them in line.
export const roomRowsOf = (entries: PendingEntry[]): Map<string, Row> => {
	const rows = new Map<string, Row>();
	for (const entry of entries) {
		for (const [k, row] of Object.entries(entry.before ?? {})) {
			if (!rows.has(k)) {
				rows.set(k, row as Row);
			}
		}
	}
	return rows;
};

// Fields of a player that only mean something on the team he was on.
const TEAM_FIELDS = new Set<string | number>([
	"rosterOrder",
	"ptModifier",
	"jerseyNumber",
]);
const ofHisTeam = (path: FieldPath) => TEAM_FIELDS.has(path[0]!);

export type TurnedDown = {
	entry: PendingEntry;
	// The player or pick somebody else has now: his row before the move, and as
	// the room has it.
	store: string;
	before: Row;
	now: Row;
};

// Which of the waiting entries can't stand once the room has `room` (the rows
// a version just changed, by record). In line: what one that is taken back had
// moved isn't there for those after it. The ones that stay lose what they
// still had to say about a player who isn't theirs any more (their changes are
// cut in place, and they are given in `cut`).
export const turnedDownMoves = (
	entries: PendingEntry[],
	room: ReadonlyMap<string, Row>,
): { out: TurnedDown[]; cut: Set<PendingEntry> } => {
	const out: TurnedDown[] = [];
	const cut = new Set<PendingEntry>();
	// Players and picks as the entries still in line find them, where that is
	// not as they were made.
	const found = new Map(room);
	const takenBack = new Set<string>();
	for (const entry of entries) {
		const { before } = entry;
		const lost = before
			? entry.changeset.changes.find((change) => {
					const k = recordKey(change.store, change.id);
					const row = before[k] as Row;
					return (
						moves(change, row) &&
						found.has(k) &&
						ownerOf(found.get(k)) !== ownerOf(row)
					);
				})
			: undefined;
		if (lost) {
			const k = recordKey(lost.store, lost.id);
			out.push({
				entry,
				store: String(lost.store),
				before: before![k] as Row,
				now: found.get(k)!,
			});
			for (const change of entry.changeset.changes) {
				const key = recordKey(change.store, change.id);
				takenBack.add(key);
				if (!found.has(key)) {
					found.set(key, (before![key] ?? null) as Row);
				}
			}
			continue;
		}

		const kept = entry.changeset.changes.filter((change) => {
			const k = recordKey(change.store, change.id);
			if (!isOwned(change) || !found.has(k)) {
				return true;
			}
			const now = found.get(k)!;
			if (before && moves(change, before[k] as Row)) {
				found.set(k, change.type === "delete" ? null : change.value);
				return true;
			}
			if (change.type === "delete" || ownerOf(change.value) === ownerOf(now)) {
				return true;
			}
			// Not a move, but to a player who was ours. (Whole, it has the move
			// that was taken back in it.)
			if (change.paths === undefined) {
				return !takenBack.has(k);
			}
			const paths = change.paths.filter((path) => !ofHisTeam(path));
			if (paths.length < change.paths.length) {
				change.paths = paths;
				cut.add(entry);
			}
			return paths.length > 0;
		});
		if (kept.length < entry.changeset.changes.length) {
			entry.changeset = { ...entry.changeset, changes: kept };
			cut.add(entry);
		}
	}
	return { out, cut };
};

// What the GM whose move it was is told.
export const turnedDownText = (
	{ store, before, now }: Omit<TurnedDown, "entry">,
	teamName: (tid: number) => string | undefined,
): string => {
	const tid = ownerOf(now);
	const team = tid === undefined || tid < 0 ? undefined : teamName(tid);
	if (store === "draftPicks") {
		return team === undefined
			? "One of the draft picks isn't there any more, so this didn't go through."
			: `One of the draft picks belongs to the ${team} now, so this didn't go through.`;
	}
	const player = now ?? before;
	const name = `${player?.firstName ?? ""} ${player?.lastName ?? ""}`.trim();
	const who = name === "" ? "One of the players" : name;
	if (team !== undefined) {
		return `The ${team} got ${name === "" ? "one of the players" : name} first, so this didn't go through.`;
	}
	return tid === -1
		? `${who} is a free agent now, so this didn't go through.`
		: `${who} isn't available any more, so this didn't go through.`;
};
