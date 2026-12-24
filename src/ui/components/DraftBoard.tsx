import { arrayMove } from "@dnd-kit/sortable";
import { useEffect, useRef, useState } from "react";
import { getCols } from "../../common/getCols.ts";
import type { View } from "../../common/types.ts";
import { toWorker } from "../util/toWorker.ts";
import { DataTable, type DataTableRow } from "./DataTable/index.tsx";
import { wrappedPlayerNameLabels } from "./PlayerNameLabels.tsx";

// A GM's draft board, in a league with a server of its own
// (worker/core/sync/draftBoard.ts): a ranking the game picks from when they
// can't. On the Draft page and Draft Scouting.

type Board = NonNullable<View<"draft">["draftBoard"]>;

const LATE_MS = 5000;

// As it was just changed, which the server has a moment later.
export const useDraftBoard = (board: Board | undefined) => {
	const key = JSON.stringify(board?.players.map(({ pid }) => pid) ?? []);
	const [pids, setPids] = useState<number[]>(JSON.parse(key));
	const known = useRef(key);
	const sent = useRef<string | undefined>(undefined);
	useEffect(() => {
		known.current = key;
		if (sent.current === undefined || sent.current === key) {
			sent.current = undefined;
			setPids(JSON.parse(key));
		}
	}, [key]);

	const change = async (next: number[]) => {
		const mine = JSON.stringify(next);
		sent.current = mine;
		setPids(next);
		try {
			await toWorker("main", "draftBoardSet", [
				...next,
				...(board?.others ?? []),
			]);
			await new Promise((resolve) => {
				setTimeout(resolve, LATE_MS);
			});
		} finally {
			// (Refused, or somebody on it has been drafted since.)
			if (sent.current === mine) {
				sent.current = undefined;
				setPids(JSON.parse(known.current));
			}
		}
	};

	return { board, pids, change };
};

type Shown = ReturnType<typeof useDraftBoard>;

export const DraftBoardButton = ({
	pid,
	pids,
	change,
}: Pick<Shown, "pids" | "change"> & { pid: number }) => {
	const i = pids.indexOf(pid);
	return i >= 0 ? (
		<button
			type="button"
			className="btn btn-xs btn-secondary"
			title="Take off your board"
			onClick={() => change(pids.filter((other) => other !== pid))}
		>
			#{i + 1} ✕
		</button>
	) : (
		<button
			type="button"
			className="btn btn-xs btn-light-bordered"
			title="Add to your board"
			onClick={() => change([...pids, pid])}
		>
			Board
		</button>
	);
};

export const DraftBoard = ({
	board,
	pids,
	change,
	challengeNoRatings,
	season,
	rankable,
}: Shown & {
	challengeNoRatings: boolean;
	season: number;
	// Everybody the page has a Board button for: somebody just added isn't on
	// the board the server has yet.
	rankable: (Omit<Board["players"][number], "injury"> & {
		injury?: Board["players"][number]["injury"];
	})[];
}) => {
	if (!board || pids.length === 0) {
		return null;
	}
	const byPid = new Map(
		[...board.players, ...rankable].map((p) => [p.pid, p] as const),
	);
	const shown = pids.flatMap((pid) => byPid.get(pid) ?? []);
	if (shown.length === 0) {
		return null;
	}
	const showDraft = shown.some((p) => p.draftYear !== shown[0]!.draftYear);
	const swap = (i: number, j: number) => {
		const next = [...pids];
		[next[i], next[j]] = [next[j]!, next[i]!];
		void change(next);
	};
	return (
		<div className="mb-3">
			<h2>Your board</h2>
			<DataTable
				cols={getCols(
					[
						"#",
						"Name",
						"Pos",
						"Age",
						"Ovr",
						"Pot",
						...(showDraft ? ["Draft"] : []),
						"",
					],
					{ Name: { width: "100%" } },
				)}
				controls="none"
				defaultSort="disableSort"
				name="DraftBoard"
				rows={shown.map((p, i): DataTableRow<"player"> => ({
					key: p.pid,
					metadata: {
						type: "player",
						pid: p.pid,
						season,
						playoffs: "regularSeason",
					},
					data: [
						i + 1,
						wrappedPlayerNameLabels({
							pid: p.pid,
							injury: p.injury,
							skills: p.ratings.skills,
							defaultWatch: p.watch,
							firstName: p.firstName,
							firstNameShort: p.firstNameShort,
							lastName: p.lastName,
						}),
						p.ratings.pos,
						p.age,
						challengeNoRatings ? null : p.ratings.ovr,
						challengeNoRatings ? null : p.ratings.pot,
						...(showDraft ? [p.draftYear] : []),
						{
							value: (
								<button
									type="button"
									className="btn btn-xs btn-light-bordered"
									title="Take off your board"
									aria-label={`Take ${p.firstName} ${p.lastName} off your board`}
									onClick={() => change(pids.filter((pid) => pid !== p.pid))}
								>
									✕
								</button>
							),
							sortValue: undefined,
							searchValue: undefined,
						},
					],
				}))}
				sortableRows={{
					onChange: ({ oldIndex, newIndex }) => {
						if (oldIndex !== newIndex) {
							void change(arrayMove(pids, oldIndex, newIndex));
						}
					},
					onSwap: swap,
				}}
			/>
		</div>
	);
};
