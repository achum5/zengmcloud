import { arrayMove } from "@dnd-kit/sortable";
import { useState, type ReactNode } from "react";
import { formatGameDate } from "../../common/calendarDates.ts";
import { faPoints, offersFor, type FaPrice } from "../../common/faOffers.ts";
import { getCols } from "../../common/getCols.ts";
import type { View } from "../../common/types.ts";
import { range } from "../../common/utils.ts";
import { useSentLater } from "../hooks/useSentLater.ts";
import { helpers } from "../util/helpers.ts";
import { useLocal } from "../util/local.ts";
import { toWorker } from "../util/toWorker.ts";
import { DataTable, type DataTableRow } from "./DataTable/index.tsx";
import { FaResultItem } from "./FaResultItem.tsx";
import { HelpPopover } from "./HelpPopover.tsx";
import { wrappedMood } from "./Mood.tsx";
import { wrappedPlayerNameLabels } from "./PlayerNameLabels.tsx";

// A GM's free agents, in a league with a server of its own
// (worker/core/sync/faSettle.ts): ranked, with what each is offered and how many
// of them to sign.

type Board = NonNullable<View<"freeAgents">["offerBoard"]>;
type Wants = NonNullable<Board["wants"]>;
type Ranked = Omit<Board["players"][number], "injury" | "contract"> & {
	injury?: Board["players"][number]["injury"];
};

// (Not text to sort or search by.)
const control = (value: ReactNode) => ({
	value,
	sortValue: undefined,
	searchValue: undefined,
});

const NOBODY: Wants = { pids: [], offers: {} };

// (Undefined: the room hasn't said what's on it yet, and what's sent takes its
// place.)
export const useFreeAgentBoard = (wants: Wants | undefined) => {
	const [shown, change] = useSentLater(wants ?? NOBODY, (next: Wants) =>
		toWorker("main", "faBoardSet", next),
	);
	return {
		known: wants !== undefined,
		wants: shown,
		change,
		toggle: (pid: number) => {
			if (!shown.pids.includes(pid)) {
				void change({ ...shown, pids: [...shown.pids, pid] });
				return;
			}
			const { [pid]: _, ...offers } = shown.offers ?? {};
			const pids = shown.pids.filter((other) => other !== pid);
			void change({ ...shown, pids, offers });
		},
	};
};

type Shown = ReturnType<typeof useFreeAgentBoard>;

export const FreeAgentBoardButton = ({
	pid,
	known,
	wants: { pids },
	toggle,
	className = "btn btn-xs",
}: Pick<Shown, "known" | "wants" | "toggle"> & {
	pid: number;
	className?: string;
}) => {
	const i = pids.indexOf(pid);
	return (
		<button
			type="button"
			className={`${className} ${i >= 0 ? "btn-secondary" : "btn-light-bordered"}`}
			disabled={!known}
			title={i >= 0 ? "Take off your board" : "Add to your board"}
			onClick={() => {
				toggle(pid);
			}}
		>
			{i >= 0 ? `#${i + 1} ✕` : "Board"}
		</button>
	);
};

const OfferSelect = ({
	canAfford,
	name,
	onChange,
	over,
	price,
}: {
	canAfford: (amount: number) => boolean;
	name: string;
	onChange: (over: number | undefined) => void;
	over: number | undefined;
	price: FaPrice;
}) => {
	const text = (amount: number) => {
		const points = Math.round(faPoints(0, price.normal, amount));
		return `${helpers.formatCurrency(amount / 1000, "M")}${points > 0 ? ` (+${points} mood)` : ""}`;
	};
	const offers = offersFor(price);
	// (One he asks for that much by now.)
	const shown = offers.findLast((offer) => offer.over <= (over ?? 0));
	return (
		<select
			className="form-select form-select-sm w-auto"
			aria-label={`Offer to ${name}`}
			value={shown?.over ?? 0}
			onChange={(event) => {
				onChange(Number(event.target.value) || undefined);
			}}
		>
			<option value={0}>{text(price.ask)}</option>
			{offers.map(({ over, amount }) => (
				<option key={over} value={over} disabled={!canAfford(amount)}>
					{text(amount)}
				</option>
			))}
		</select>
	);
};

const dayText = ({ daysLeft, day, date }: Board["results"][number]) =>
	day === undefined
		? `${daysLeft} ${helpers.plural("day", daysLeft)} left`
		: day === 0
			? "Preseason"
			: date === undefined
				? `Day ${day}`
				: formatGameDate(date, "monthDay");

const Results = ({ results }: Pick<Board, "results">) => {
	const [picked, setPicked] = useState<string | undefined>();
	const result = results.find(({ key }) => key === picked) ?? results[0];
	if (!result) {
		return null;
	}
	return (
		<div className="mb-3">
			<div className="d-flex align-items-center gap-2 mb-2">
				<h2 className="mb-0">Results</h2>
				<select
					className="form-select form-select-sm w-auto"
					aria-label="Day"
					value={result.key}
					onChange={(event) => {
						setPicked(event.target.value);
					}}
				>
					{results.map((row) => (
						<option key={row.key} value={row.key}>
							{dayText(row)}
						</option>
					))}
				</select>
			</div>
			{result.items.map((item, i) => (
				<FaResultItem key={i} item={item} />
			))}
		</div>
	);
};

export const FreeAgentBoard = ({
	board,
	canAfford,
	change,
	challengeNoRatings,
	numRosterSpots,
	rankable,
	readOnly,
	season,
	toggle,
	wants,
}: Omit<Shown, "known"> & {
	board: Board;
	// (In thousands.)
	canAfford: (amount: number) => boolean;
	challengeNoRatings: boolean;
	numRosterSpots: number;
	// Everybody the page has a Board button for: somebody just added isn't on
	// the board the server has yet.
	rankable: Ranked[];
	readOnly: boolean;
	season: number;
}) => {
	const { maxContract, minContract } = useLocal(["maxContract", "minContract"]);
	const { pids, offers, most } = wants;
	const byPid = new Map<number, Ranked>(
		[...rankable, ...board.players].map((p) => [p.pid, p]),
	);
	const shown = pids.flatMap((pid) => byPid.get(pid) ?? []);
	const move = (oldIndex: number, newIndex: number) => {
		if (oldIndex !== newIndex) {
			void change({ ...wants, pids: arrayMove([...pids], oldIndex, newIndex) });
		}
	};
	const colKeys = window.mobile
		? ["#", "Name", "Offer", "", "Mood", "Pos", "Age", "Ovr", "Pot"]
		: ["#", "Name", "Pos", "Age", "Ovr", "Pot", "Mood", "Offer", ""];
	const open = Math.max(0, numRosterSpots);

	return (
		<>
			{shown.length > 0 ? (
				<div className="mb-3">
					<h2>
						Your board{" "}
						<HelpPopover title="Your board">
							<p>
								All boards are settled at once: every day in free agency, one
								player a team, and before each day's games in the season.
							</p>
							<p>
								If others want him too, it's drawn. His mood toward you and 1
								for every 5% you pay above his normal price make your points,
								and each point gives you better odds. Above 2, points count
								half.
							</p>
							<p className="mb-0">
								Lose him and you go for your next one, so rank them just as you
								want them.
							</p>
						</HelpPopover>
					</h2>
					<DataTable
						cols={getCols(colKeys, { Name: { width: "100%" } })}
						controls="none"
						defaultSort="disableSort"
						name="FreeAgentBoard"
						rows={shown.map((p, i): DataTableRow<"player"> => {
							const { contractAmount, willing } = p.mood.user;
							const name = `${p.firstName} ${p.lastName}`;
							const price = {
								normal: board.normal[p.pid] ?? contractAmount,
								ask: contractAmount,
								minContract,
								maxContract,
							};
							const offer = !willing ? (
								<span className="badge text-bg-danger">Won't sign</span>
							) : !canAfford(contractAmount) ? (
								<span className="badge text-bg-danger">Can't afford</span>
							) : readOnly ? (
								helpers.formatCurrency(contractAmount / 1000, "M")
							) : (
								<OfferSelect
									canAfford={canAfford}
									name={name}
									price={price}
									over={offers?.[p.pid]}
									onChange={(over) => {
										const { [p.pid]: _, ...others } = offers ?? {};
										void change({
											...wants,
											offers:
												over === undefined
													? others
													: { ...others, [p.pid]: over },
										});
									}}
								/>
							);
							const cells: Record<string, DataTableRow["data"][number]> = {
								"#": i + 1,
								Name: wrappedPlayerNameLabels({
									pid: p.pid,
									injury: p.injury,
									skills: p.ratings.skills,
									defaultWatch: p.watch,
									firstName: p.firstName,
									firstNameShort: p.firstNameShort,
									lastName: p.lastName,
								}),
								Pos: p.ratings.pos,
								Age: p.age,
								Ovr: challengeNoRatings ? null : p.ratings.ovr,
								Pot: challengeNoRatings ? null : p.ratings.pot,
								Mood: wrappedMood({ defaultType: "user", maxWidth: true, p }),
								Offer: control(offer),
								"": control(
									readOnly ? null : (
										<button
											type="button"
											className="btn btn-xs btn-light-bordered"
											title="Take off your board"
											aria-label={`Take ${name} off your board`}
											onClick={() => {
												toggle(p.pid);
											}}
										>
											✕
										</button>
									),
								),
							};
							return {
								key: p.pid,
								metadata: {
									type: "player",
									pid: p.pid,
									season,
									playoffs: "regularSeason",
								},
								data: colKeys.map((key) => cells[key]!),
							};
						})}
						sortableRows={
							readOnly
								? undefined
								: {
										onChange: ({ oldIndex, newIndex }) => {
											move(oldIndex, newIndex);
										},
										onSwap: (i, j) => {
											const next = [...pids];
											[next[i], next[j]] = [next[j]!, next[i]!];
											void change({ ...wants, pids: next });
										},
									}
						}
					/>
					{readOnly ? null : (
						<div className="d-flex align-items-center gap-2 mt-2">
							<label htmlFor="fa-board-most">Sign at most</label>
							<select
								id="fa-board-most"
								className="form-select form-select-sm w-auto"
								value={most ?? ""}
								onChange={(event) => {
									const { value } = event.target;
									void change({
										...wants,
										most: value === "" ? undefined : Number(value),
									});
								}}
							>
								<option value="">Open roster spots ({open})</option>
								{range(0, Math.max(board.maxRosterSize, most ?? 0) + 1).map(
									(n) => (
										<option key={n} value={n}>
											{n}
										</option>
									),
								)}
							</select>
						</div>
					)}
				</div>
			) : null}
			<Results results={board.results} />
		</>
	);
};
