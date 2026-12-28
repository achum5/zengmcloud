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
import {
	isSingleGameSimLabel,
	isTimelineAdvanceLabel,
} from "../actionLabels.ts";
import { changeIdOf } from "../outbox.ts";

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
// AND SO IS A GAME THE ROOM ALREADY HAS. A phone sims its GM's game and loses
// its line; the league can't wait for it, and plays the game itself. Whichever
// result gets to the room first is the game. The other used to stay for good on
// the device that played it, his players' stats and his team's record with it,
// and go up with whatever he did next; and a whole day simmed twice went up a
// second time, over the first. A sim's result is taken back like a move: all of
// it, and whatever this device went on to sim from it.
//
// For that, a waiting move or sim keeps each record as it was before it
// (ChangesetEntry.before, and undo), brought up to date as versions land
// underneath.

type PendingEntry = Omit<ChangesetEntry, "seq">;
type Row = Record<string, any> | null;

export const recordKey = (store: unknown, id: unknown) =>
	`${String(store)}:${String(id)}`;

const OWNED_STORES = new Set(["players", "draftPicks"]);
const isOwned = (change: SyncChange) => OWNED_STORES.has(String(change.store));

const ownerOf = (row: Row | undefined): number | undefined => row?.tid;

// Whether this device knows what an entry's record was before it, and what.
type KeptBefore = Pick<PendingEntry, "before" | "undo" | "was">;
export const knowsBefore = (entry: KeptBefore, k: string): boolean =>
	(entry.before !== undefined && Object.hasOwn(entry.before, k)) ||
	(entry.undo !== undefined && Object.hasOwn(entry.undo, k)) ||
	(entry.was !== undefined && Object.hasOwn(entry.was, k));
export const rowBefore = (
	entry: KeptBefore,
	k: string,
	change: SyncChange | undefined,
): Row | undefined => {
	const undo = entry.undo?.[k] ?? entry.was?.[k];
	return undo !== undefined && change?.type === "put"
		? applyPatch(change.value, undo, { loose: true })
		: (entry.before?.[k] as Row | undefined);
};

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

// What the room has of every record a waiting move or sim keeps: as it was
// before the first of them in line. (A sim's are worked out when they are asked
// for: a day's are thousands.)
export type RoomRows = {
	size: number;
	has: (k: string) => boolean;
	get: (k: string) => Row | undefined;
};
export const roomRowsOf = (entries: PendingEntry[]): RoomRows => {
	const first = new Map<string, [PendingEntry, SyncChange | undefined]>();
	for (const entry of entries) {
		if (
			entry.before === undefined &&
			entry.undo === undefined &&
			entry.was === undefined
		) {
			continue;
		}
		for (const change of entry.changeset.changes) {
			const k = recordKey(change.store, change.id);
			if (!first.has(k) && knowsBefore(entry, k)) {
				first.set(k, [entry, change]);
			}
		}
		for (const k of Object.keys(entry.before ?? {})) {
			if (!first.has(k)) {
				first.set(k, [entry, undefined]);
			}
		}
	}
	const rows = new Map<string, Row | undefined>();
	return {
		size: first.size,
		has: (k) => first.has(k),
		get: (k) => {
			const found = first.get(k);
			if (found && !rows.has(k)) {
				rows.set(k, rowBefore(found[0], k, found[1]));
			}
			return rows.get(k);
		},
	};
};

// The settings that say where the league is: a day of free agents gone, a day's
// end run, a phase begun.
const TURNS = new Set<unknown>(["phase", "daysLeft", "dayCloseDue"]);

// What a change to the league played, or moved it on by: what the league can
// only do once.
export const turnsOf = (
	changes: readonly SyncChange[],
	action: string,
): Map<string, Row> => {
	const turns = new Map<string, Row>();
	const advance = isTimelineAdvanceLabel(action);
	for (const change of changes) {
		if (change.store === "games" && change.type === "put") {
			turns.set(recordKey("games", change.id), change.value);
		} else if (
			advance &&
			change.store === "gameAttributes" &&
			TURNS.has(change.id)
		) {
			turns.set(recordKey("gameAttributes", change.id), null);
		}
	}
	return turns;
};

// The same of a waiting entry. (A game it only wrote something on - a note - is
// not one it played. One an older build queued says nothing of what was before
// it: a game's label does.)
const playedBy = (entry: PendingEntry): string[] => {
	const { action, changeset } = entry;
	if (
		entry.before === undefined &&
		entry.undo === undefined &&
		!isSingleGameSimLabel(action)
	) {
		return [];
	}
	return [...turnsOf(changeset.changes, action).keys()].filter(
		(k) => !k.startsWith("games:") || !entry.before?.[k],
	);
};

// What a sim adds to: anything simmed on top of a game that is taken back has
// that game in it.
const TALLIES = new Set(["players", "teamSeasons", "teamStats"]);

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
	// the room has it. Of a sim: the game, as the room has it, or the setting
	// that says the league has moved on.
	store: string;
	before: Row;
	now: Row;
	// Another piece of a change already given here.
	more?: boolean;
};

// Which of the waiting entries can't stand once the room has `room` (the rows
// a version just changed, by record) and has played `turns` (turnsOf). In line:
// what one that is taken back had moved isn't there for those after it. The ones
// that stay lose what they still had to say about a player who isn't theirs any
// more (their changes are cut in place, and they are given in `cut`).
export const turnedDownMoves = (
	entries: PendingEntry[],
	room: ReadonlyMap<string, Row>,
	turns: ReadonlyMap<string, Row> = new Map(),
): { out: TurnedDown[]; cut: Set<PendingEntry> } => {
	const out: TurnedDown[] = [];
	const cut = new Set<PendingEntry>();
	// Players and picks as the entries still in line find them, where that is
	// not as they were made.
	const found = new Map(room);
	const takenBack = new Set<string>();
	// The last sim taken back, for one made on top of it.
	let simGone: TurnedDown | undefined;

	// Why a change (all its pieces) can't stand.
	const lostOf = (
		pieces: PendingEntry[],
	): Omit<TurnedDown, "entry"> | undefined => {
		// (Its first piece is the room's: so is the rest of it.)
		if (pieces[0]!.continues) {
			return undefined;
		}
		if (turns.size > 0) {
			for (const piece of pieces) {
				for (const k of playedBy(piece)) {
					if (turns.has(k)) {
						return {
							store: k.split(":")[0]!,
							before: null,
							now: turns.get(k)!,
						};
					}
				}
			}
		}
		for (const entry of pieces) {
			for (const change of entry.changeset.changes) {
				const k = recordKey(change.store, change.id);
				if (
					simGone !== undefined &&
					entry.undo !== undefined &&
					takenBack.has(k) &&
					TALLIES.has(String(change.store))
				) {
					return { store: simGone.store, before: null, now: simGone.now };
				}
				if (!isOwned(change) || !found.has(k) || !knowsBefore(entry, k)) {
					continue;
				}
				const before = rowBefore(entry, k, change);
				if (
					moves(change, before) &&
					ownerOf(found.get(k)) !== ownerOf(before)
				) {
					return {
						store: String(change.store),
						before: before!,
						now: found.get(k)!,
					};
				}
			}
		}
	};

	let gone: { changeId: string; lost?: Omit<TurnedDown, "entry"> } | undefined;
	for (const [i, entry] of entries.entries()) {
		const changeId = changeIdOf(entry.id);
		if (gone?.changeId !== changeId) {
			gone = {
				changeId,
				lost: lostOf(
					entries.filter(
						(other, j) => j >= i && changeIdOf(other.id) === changeId,
					),
				),
			};
		} else if (gone.lost) {
			gone.lost = { ...gone.lost, more: true };
		}
		if (gone.lost) {
			const turnedDown = { ...gone.lost, entry };
			out.push(turnedDown);
			if (entry.undo !== undefined) {
				simGone = turnedDown;
			}
			for (const change of entry.changeset.changes) {
				const k = recordKey(change.store, change.id);
				takenBack.add(k);
				if (!found.has(k) && isOwned(change) && knowsBefore(entry, k)) {
					found.set(k, rowBefore(entry, k, change) ?? null);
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
			if (knowsBefore(entry, k) && moves(change, rowBefore(entry, k, change))) {
				found.set(k, change.type === "delete" ? null : change.value);
				return true;
			}
			if (change.type === "delete") {
				return true;
			}
			if (ownerOf(change.value) === ownerOf(now)) {
				// (Whole, on a game that was taken back: that game is in it.)
				return !(
					simGone !== undefined &&
					takenBack.has(k) &&
					change.paths === undefined &&
					change.patch === undefined
				);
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
	if (store === "games") {
		const [home, away] = ((now?.teams ?? []) as { tid: number }[]).map(
			({ tid }) => teamName(tid),
		);
		return home === undefined || away === undefined
			? "The league had already played this game, so the one from this device doesn't count."
			: `The league had already played ${away} at ${home}, so the one from this device doesn't count.`;
	}
	if (store === "gameAttributes") {
		return "The league had already moved on from another device, so this sim doesn't count.";
	}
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
