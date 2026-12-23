import { PLAYER } from "../../../common/constants.ts";
import { DataTable } from "../../components/DataTable/index.tsx";
import { helpers } from "../../util/helpers.ts";
import { toWorker } from "../../util/toWorker.ts";
import { getCols } from "../../../common/getCols.ts";
import type { View } from "../../../common/types.ts";
import playerRetireJerseyNumberDialog, {
	type RetireJerseyNumberPlayer,
} from "./playerRetireJerseyNumberDialog.tsx";
import { wrappedPlayerNameLabels } from "../../components/PlayerNameLabels.tsx";
import type { DataTableRow } from "../../components/DataTable/index.tsx";
import { styleGrid11 } from "../../components/ActionButton.tsx";
import { wrappedActionCell } from "../../components/wrappedActionCell.ts";
import { isSchoolTid } from "../../../common/college.ts";

const Players = ({
	gmHistory,
	godMode,
	players,
	season,
	stats,
	tid,
	userTid,
}: Pick<View<"teamHistory">, "stats" | "tid"> & {
	// GM History has no jersey retirement, so no retirableJerseyNumbers
	players: (Omit<
		View<"teamHistory">["players"][number],
		"retirableJerseyNumbers" | "preRetiredJerseyNumber"
	> & {
		retirableJerseyNumbers?: Record<string, number[]>;
		preRetiredJerseyNumber?: string;
	})[];
} & (
		| {
				gmHistory?: undefined;
				godMode: boolean;
				season: number;
				userTid: number;
		  }
		| {
				gmHistory: true;
				godMode?: undefined;
				season?: undefined;
				userTid?: undefined;
		  }
	)) => {
	const includeRetireJerseyButton = (tid === userTid || godMode) && !gmHistory;

	const retireJerseyNumber = async (p: RetireJerseyNumberPlayer) => {
		// Season can only can be undefined if gmHistory is true, but then there are no jersey retirements
		if (season === undefined) {
			return;
		}

		let number: string | undefined;
		const numbers = Object.keys(p.retirableJerseyNumbers);
		if (numbers.length === 1) {
			number = numbers[0];
		} else if (numbers.length > 1) {
			number = await playerRetireJerseyNumberDialog(p);
		}
		if (!number) {
			return;
		}

		const seasonTeamInfo = p.retirableJerseyNumbers[number]?.at(-1) ?? season;

		await toWorker("main", "retiredJerseyNumberUpsert", {
			tid,
			info: {
				number,
				seasonRetired: season,
				seasonTeamInfo,
				pid: p.pid,
				text: "",
			},
		});
	};

	// Pre-retire toggle: the team retires his number when he retires, and
	// nobody else wears it till then.
	const preRetireJerseyNumber = async (
		p: RetireJerseyNumberPlayer,
		on: boolean,
	) => {
		let number: string | undefined;
		if (on) {
			const numbers = Object.keys(p.retirableJerseyNumbers);
			if (numbers.length === 1) {
				number = numbers[0];
			} else if (numbers.length > 1) {
				number = await playerRetireJerseyNumberDialog(p, true);
			}
			if (!number) {
				return;
			}
		}

		await toWorker("main", "preRetireJerseyNumber", {
			tid,
			pid: p.pid,
			number,
		});
	};

	// A school's: who made it to the pros.
	const showDrafted =
		isSchoolTid(tid) || players.some((p) => p.drafted !== undefined);
	const cols = getCols(
		[
			"Name",
			"Pos",
			...stats.map((stat) => `stat:${stat}`),
			"Titles",
			"Last Season",
			...(showDrafted ? ["Drafted"] : []),
			"Actions",
		],
		{
			// On GM History this includes the team, like "2027 ATL"
			"Last Season": {
				align: "left",
			},
			Titles: {
				titleReact: <span className="ring" />,
			},
			Drafted: {
				align: "right",
				desc: "Draft year and pick",
				sortSequence: ["asc", "desc"],
				sortType: "number",
			},
		},
	);
	if (!includeRetireJerseyButton) {
		cols.pop();
	}

	const rows: DataTableRow<"player">[] = players.map((p) => {
		const { retirableJerseyNumbers } = p;

		const canRetireJerseyNumber =
			!!retirableJerseyNumbers &&
			Object.keys(retirableJerseyNumbers).length > 0 &&
			p.tid !== tid;

		const hasMultipleNumbers =
			!!retirableJerseyNumbers &&
			Object.keys(retirableJerseyNumbers).length > 1;

		// Still playing (pro teams only): his number can be pre-retired. One
		// he wears here now counts before he has played in it.
		const canPreRetire = p.tid >= PLAYER.FREE_AGENT && !isSchoolTid(tid);
		const preRetirableJerseyNumbers = { ...retirableJerseyNumbers };
		if (p.tid === tid && p.jerseyNumber !== undefined && season !== undefined) {
			preRetirableJerseyNumbers[p.jerseyNumber] ??= [season];
		}
		const preRetired = p.preRetiredJerseyNumber !== undefined;

		return {
			key: p.pid,
			metadata: {
				type: "player",
				pid: p.pid,
				season: "career",
				playoffs: "regularSeason",
			},
			data: [
				wrappedPlayerNameLabels({
					injury: p.injury,
					jerseyNumber: p.jerseyNumber,
					pid: p.pid,
					defaultWatch: p.watch,
					firstName: p.firstName,
					firstNameShort: p.firstNameShort,
					lastName: p.lastName,
				}),
				p.pos,
				...stats.map((stat) => helpers.roundStat(p.careerStats[stat], stat)),
				p.numRings,
				p.lastYr,
				...(showDrafted
					? [
							p.drafted
								? {
										value: `${p.drafted.year} (${p.drafted.round}-${p.drafted.pick})`,
										sortValue: 100 * p.drafted.round + p.drafted.pick,
									}
								: null,
						]
					: []),
				...(includeRetireJerseyButton
					? [
							// d-inline-grid stuff is from https://x.com/wesbos/status/1834242925401694490
							wrappedActionCell(
								<div className="d-flex align-items-center gap-2 text-nowrap">
									<button
										className="btn btn-light-bordered btn-xs d-inline-grid text-start"
										disabled={!canRetireJerseyNumber}
										onClick={() => {
											if (retirableJerseyNumbers) {
												retireJerseyNumber({ ...p, retirableJerseyNumbers });
											}
										}}
									>
										<span
											style={styleGrid11}
											className={
												hasMultipleNumbers ? "opacity-0" : "opacity-100"
											}
										>
											Retire jersey
										</span>
										<span
											style={styleGrid11}
											className={
												hasMultipleNumbers ? "opacity-100" : "opacity-0"
											}
										>
											Retire jersey...
										</span>
									</button>
									{canPreRetire ? (
										<div
											className="form-check form-switch mb-0"
											title={
												preRetired
													? `#${p.preRetiredJerseyNumber} is retired when he retires`
													: "Retire his number when he retires"
											}
										>
											<input
												className="form-check-input"
												type="checkbox"
												id={`pre-retire-${p.pid}`}
												checked={preRetired}
												disabled={
													!preRetired &&
													Object.keys(preRetirableJerseyNumbers).length === 0
												}
												onChange={(event) => {
													preRetireJerseyNumber(
														{
															...p,
															retirableJerseyNumbers: preRetirableJerseyNumbers,
														},
														event.target.checked,
													);
												}}
											/>
											<label
												className="form-check-label"
												htmlFor={`pre-retire-${p.pid}`}
											>
												Pre-retire
											</label>
										</div>
									) : null}
								</div>,
							),
						]
					: []),
			],
			classNames: {
				// Highlight active and HOF players
				"table-danger": p.hof,
				"table-info": p.tid > PLAYER.RETIRED && p.tid !== tid, // On other team
				"table-success": p.tid === tid, // On this team
			},
		};
	});

	return (
		<>
			<p>
				Players currently on {gmHistory ? "your" : "this"} team are{" "}
				<span className="text-success">highlighted in green</span>. Other active
				players are <span className="text-info">highlighted in blue</span>.
				Players in the Hall of Fame are{" "}
				<span className="text-danger">highlighted in red</span>.
			</p>
			<DataTable
				cols={cols}
				defaultSort={[2, "desc"]}
				name="TeamHistory"
				rows={rows}
				pagination
			/>
		</>
	);
};

export default Players;
