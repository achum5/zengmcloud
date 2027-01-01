import { DataTable } from "../../components/DataTable/index.tsx";
import { helpers } from "../../util/helpers.ts";
import { getCols } from "../../../common/getCols.ts";
import type { View } from "../../../common/types.ts";
import { Dropdown } from "react-bootstrap";
import {
	wrappedContractAmount,
	wrappedContractExp,
} from "../../components/contract.tsx";
import { wrappedPlayerNameLabels } from "../../components/PlayerNameLabels.tsx";
import type { HandleToggle } from "./index.tsx";
import { range } from "../../../common/utils.ts";
import { wrappedSafeHtml } from "../../components/SafeHtml.tsx";

type HandleBulk = (
	type: "check" | "clear" | "checkUntouchable",
	tid: number,
	playerOrPick: "pick" | "player",
	draftRoundOnly?: number,
) => Promise<void>;

type TradeProps = View<"trade">;
type Stats = TradeProps["stats"];
type Picks = TradeProps["inTrade"][number]["picks"];
type Roster = TradeProps["inTrade"][number]["roster"];

const genPlayerRows = (
	players: Roster,
	handleToggle: HandleToggle,
	tid: number,
	stats: Stats,
	challengeNoRatings: boolean,
) => {
	return players.map((p) => {
		return {
			key: p.pid,
			data: [
				{
					value: (
						<input
							className="form-check-input"
							type="checkbox"
							aria-label={`Include ${p.firstName} ${p.lastName} in trade`}
							title={p.untradableMsg}
							checked={p.included}
							disabled={p.untradable}
							onChange={() => {
								handleToggle(tid, "player", "include", p.pid);
							}}
						/>
					),
					searchValue: undefined,
					sortValue: undefined,
				},
				{
					title: p.untradableMsg ?? "Exclude this player from counter offers",
					value: (
						<input
							className="form-check-input"
							type="checkbox"
							aria-label={`Exclude ${p.firstName} ${p.lastName} from counter offers`}
							checked={p.excluded || p.untradable}
							disabled={p.untradable}
							onChange={() => {
								handleToggle(tid, "player", "exclude", p.pid);
							}}
						/>
					),
					searchValue: undefined,
					sortValue: undefined,
				},
				wrappedPlayerNameLabels({
					pid: p.pid,
					injury: p.injury,
					jerseyNumber: p.jerseyNumber,
					skills: p.ratings.skills,
					defaultWatch: p.watch,
					firstName: p.firstName,
					firstNameShort: p.firstNameShort,
					lastName: p.lastName,
				}),
				p.ratings.pos,
				p.age,
				!challengeNoRatings ? p.ratings.ovr : null,
				!challengeNoRatings ? p.ratings.pot : null,
				wrappedContractAmount(p),
				wrappedContractExp(p),
				...stats.map((stat) => helpers.roundStat(p.stats[stat], stat)),
			],
			classNames: {
				"table-danger": (p.excluded || p.untradable) && !p.included,
				"table-success": p.included,
			},
		};
	});
};

const genPickRows = (picks: Picks, handleToggle: HandleToggle, tid: number) => {
	return picks.map((pick) => {
		return {
			key: pick.dpid,
			data: [
				{
					value: (
						<input
							className="form-check-input"
							name="other-dpids"
							type="checkbox"
							aria-label="Include this pick in trade"
							checked={pick.included}
							onChange={() => {
								handleToggle(tid, "pick", "include", pick.dpid);
							}}
						/>
					),
					searchValue: undefined,
					sortValue: undefined,
				},
				{
					value: (
						<input
							className="form-check-input"
							type="checkbox"
							aria-label="Exclude this pick from counter offers"
							title="Exclude this pick from counter offers"
							checked={pick.excluded}
							onChange={() => {
								handleToggle(tid, "pick", "exclude", pick.dpid);
							}}
						/>
					),
					searchValue: undefined,
					sortValue: undefined,
				},
				wrappedSafeHtml(pick.desc),
			],
			classNames: {
				"table-danger": pick.excluded && !pick.included,
				"table-success": pick.included,
			},
		};
	});
};

const pickCols = getCols(["", "X", "Draft Picks"], {
	"": {
		sortSequence: [],
	},
	"Draft Picks": {
		width: "100%",
	},
});

const AssetList = ({
	challengeNoRatings,
	handleBulk,
	handleToggle,
	hasUntouchables,
	numDraftRounds,
	picks,
	roster,
	side,
	stats,
	tid,
}: {
	challengeNoRatings: boolean;
	handleBulk: HandleBulk;
	handleToggle: HandleToggle;
	hasUntouchables?: boolean;
	numDraftRounds: number;
	picks: Picks;
	roster: Roster;
	// Of the trade: 0 for the user's.
	side: number;
	stats: Stats;
	tid: number;
}) => {
	const playerCols = getCols(
		[
			"",
			"X",
			"Name",
			"Pos",
			"Age",
			"Ovr",
			"Pot",
			"Contract",
			"Exp",
			...stats.map((stat) => `stat:${stat}`),
		],
		{
			"": {
				sortSequence: [],
				noSearch: true,
			},
			Name: {
				width: "100%",
			},
		},
	);

	const playerRows = genPlayerRows(
		roster,
		handleToggle,
		tid,
		stats,
		challengeNoRatings,
	);
	const pickRows = genPickRows(picks, handleToggle, tid);

	const key = side === 0 ? "User" : side === 1 ? "Other" : `Other${side}`;

	return (
		<div className="row">
			<div className="col-xl-9">
				<Dropdown className="d-inline-block mb-2">
					<Dropdown.Toggle
						variant="secondary"
						id={`trade-players-bulk-${key}`}
						className="btn-sm"
					>
						Bulk exclude
					</Dropdown.Toggle>
					<Dropdown.Menu>
						<Dropdown.Item
							onClick={() => {
								handleBulk("check", tid, "player");
							}}
						>
							Make all untradeable
						</Dropdown.Item>
						{hasUntouchables ? (
							<Dropdown.Item
								onClick={() => {
									handleBulk("checkUntouchable", tid, "player");
								}}
							>
								Make untouchables untradeable
							</Dropdown.Item>
						) : null}
						<Dropdown.Item
							onClick={() => {
								handleBulk("clear", tid, "player");
							}}
						>
							Clear all untradeable
						</Dropdown.Item>
					</Dropdown.Menu>
				</Dropdown>
				<DataTable
					className="datatable-negative-margin-top"
					cols={playerCols}
					defaultSort={[5, "desc"]}
					defaultStickyCols={window.mobile ? 2 : 3}
					fluid
					name={`Trade:${key}`}
					rows={playerRows}
				/>
			</div>
			<div className="col-xl-3">
				<Dropdown className="d-inline-block mb-2">
					<Dropdown.Toggle
						variant="secondary"
						id={`trade-picks-bulk-${key}`}
						className="btn-sm"
					>
						Bulk exclude
					</Dropdown.Toggle>
					<Dropdown.Menu>
						<Dropdown.Item
							onClick={() => {
								handleBulk("check", tid, "pick");
							}}
						>
							Make all untradeable
						</Dropdown.Item>
						{range(numDraftRounds).map((i) => (
							<Dropdown.Item
								key={i}
								onClick={() => {
									handleBulk("check", tid, "pick", i + 1);
								}}
							>
								Make all {helpers.ordinal(i + 1)} round picks untradeable
							</Dropdown.Item>
						))}
						<Dropdown.Item
							onClick={() => {
								handleBulk("clear", tid, "pick");
							}}
						>
							Clear all untradeable
						</Dropdown.Item>
					</Dropdown.Menu>
				</Dropdown>
				<DataTable
					className="datatable-negative-margin-top"
					cols={pickCols}
					controls="menu"
					defaultSort={[1, "asc"]}
					fluid
					name={`Trade:Picks:${key}`}
					rows={pickRows}
				/>
			</div>
		</div>
	);
};

export default AssetList;
