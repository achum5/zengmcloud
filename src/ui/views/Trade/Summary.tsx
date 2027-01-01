import { helpers } from "../../util/helpers.ts";
import type { TradeTeams, View } from "../../../common/types.ts";
import clsx from "clsx";
import { PlayerNameLabels } from "../../components/PlayerNameLabels.tsx";
import { ContractAmount, ContractExp } from "../../components/contract.tsx";
import type { HandleSend, HandleToggle } from "./index.tsx";
import type { MissingAsset } from "../../../worker/views/savedTrades.ts";
import type { Ref } from "react";
import { orderBy } from "../../../common/utils.ts";
import { SafeHtml } from "../../components/SafeHtml.tsx";
import { useLocal } from "../../util/local.ts";
import { isMultiTeam } from "../../../common/tradeSides.ts";
import { HelpPopover } from "../../components/HelpPopover.tsx";
import { TradeMoodLine } from "../../components/TradeMood.tsx";
import {
	MAX_TEAM_OVR_DELTA_SYMBOLS,
	TEAM_OVR_DELTA_BAND,
	teamOvrDeltaBandLabel,
	teamOvrDeltaSymbols,
} from "../../../common/teamRatings.ts";

// Arrow is https://icons.getbootstrap.com/icons/arrow-right/ v1.8.1
export const arrow = (
	<svg
		xmlns="http://www.w3.org/2000/svg"
		width="14"
		height="14"
		fill="currentColor"
		viewBox="0 0 16 16"
		style={{ marginBottom: 1 }}
	>
		<path
			fillRule="evenodd"
			d="M1 8a.5.5 0 0 1 .5-.5h11.793l-3.147-3.146a.5.5 0 0 1 .708-.708l4 4a.5.5 0 0 1 0 .708l-4 4a.5.5 0 0 1-.708-.708L13.293 8.5H1.5A.5.5 0 0 1 1 8z"
		/>
	</svg>
);

// How a trade moves a team's rating. With team ratings hidden this shows only
// the CHANGE - the whole point of the setting is that you don't know how good a
// team is, but you should still be able to tell whether a deal helps you.
export const OvrChange = ({
	after,
	before,
}: {
	after: number;
	before: number;
}) => {
	const { hideTeamRatings } = useLocal(["hideTeamRatings"]);

	const className = clsx({
		"text-success": after > before,
		"text-danger": before > after,
	});

	if (hideTeamRatings) {
		// Bands of five rather than the exact number - an exact delta is a way to
		// solve for a hidden player rating one swap at a time. See
		// teamOvrDeltaSymbols.
		const diff = after - before;
		return (
			<span className={className} title={teamOvrDeltaBandLabel(diff)}>
				{teamOvrDeltaSymbols(diff)}
			</span>
		);
	}

	return (
		<>
			{before} {arrow} <span className={className}>{after}</span>
		</>
	);
};

// WHAT THE PLUSES MEAN, in the same "?" popover the rest of the site uses.
//
// The signs are only legible once you know the scale - "++" could be twice "+"
// or the second of five - and a hover tooltip on one value tells you about that
// value, not about the system. Renders NOTHING when ratings are visible, since
// there are no bands then: the exact number is on screen.
export const OvrChangeHelp = () => {
	const { challengeNoRatings, hideTeamRatings } = useLocal([
		"challengeNoRatings",
		"hideTeamRatings",
	]);

	if (!hideTeamRatings || challengeNoRatings) {
		return null;
	}

	return (
		<HelpPopover title="Team ovr change">
			<p>
				Team ratings are hidden in this league, so a trade shows how much it
				moves each team rather than the rating it moves them to. The change is
				rounded into bands of five, so you can see the size of a deal without
				being able to work out anyone&rsquo;s exact rating from it.
			</p>
			<table className="table table-sm mb-0">
				<tbody>
					{/* Derived from the same functions that draw the cells, so the
					    key cannot drift from what it is explaining. */}
					{Array.from({ length: MAX_TEAM_OVR_DELTA_SYMBOLS }, (_, i) => {
						const smallest = i * TEAM_OVR_DELTA_BAND + 1;
						return (
							<tr key={smallest}>
								<td className="text-success py-1">
									{teamOvrDeltaSymbols(smallest)}
								</td>
								<td className="py-1">{teamOvrDeltaBandLabel(smallest)}</td>
							</tr>
						);
					})}
					<tr>
						<td className="py-1">{teamOvrDeltaSymbols(0)}</td>
						<td className="py-1">{teamOvrDeltaBandLabel(0)}</td>
					</tr>
				</tbody>
			</table>
			<p className="mt-2 mb-0">Minus signs mean the same sizes downward.</p>
		</HelpPopover>
	);
};

export const MissingAssets = ({
	missingAssets,
}: {
	missingAssets: MissingAsset[];
}) => {
	return (
		<>
			<h4 className="fw-bold mb-1 text-danger">Assets no longer available:</h4>
			<ul className="list-unstyled mb-0">
				{missingAssets.map((asset, i) => {
					return (
						<li key={i}>
							{asset.type === "deletedPlayer" ? (
								<span className="text-danger">
									Player {asset.pid} was deleted
								</span>
							) : asset.type === "noLongerOnTeam" ? (
								<>
									<PlayerNameLabels
										pid={asset.pid}
										legacyName={asset.name}
										pos={asset.pos}
										hideFace
									/>
									<div className="ms-2 text-danger">Not on roster</div>
								</>
							) : asset.type === "retired" ? (
								<>
									<PlayerNameLabels
										pid={asset.pid}
										legacyName={asset.name}
										pos={asset.pos}
										hideFace
									/>
									<div className="ms-2 text-danger">Retired</div>
								</>
							) : asset.type === "untradable" ? (
								<>
									<PlayerNameLabels
										pid={asset.pid}
										legacyName={asset.name}
										pos={asset.pos}
										hideFace
									/>
									<div className="ms-2 text-danger">{asset.message}</div>
								</>
							) : asset.type === "tradedPick" ? (
								<>
									<SafeHtml dirty={asset.desc} />
									<div className="ms-2 text-danger">Traded away</div>
								</>
							) : asset.type === "pastDraft" ? (
								<>
									Draft pick
									<div className="ms-2 text-danger">Draft already happened</div>
								</>
							) : (
								"???"
							)}
						</li>
					);
				})}
			</ul>
		</>
	);
};

const NewAssetIcon = () => {
	return (
		<div
			className="rounded-circle bg-info align-self-center me-1"
			style={{
				height: 8,
				width: 8,
			}}
		/>
	);
};

type SummaryPlayer =
	View<"trade">["summary"]["teams"][number]["gets"]["trade"][number];
type SummaryPlayerWithInfo =
	View<"tradeProposals">["ai"]["offers"][number]["summary"]["teams"][number]["gets"]["trade"][number];

// Who each of the players a team gives up goes to
export const getToTids = (
	summary: Pick<View<"trade">["summary"], "teams">,
	t: View<"trade">["summary"]["teams"][number],
) =>
	t.trade.map(
		(p) =>
			summary.teams.find(({ gets }) =>
				gets.trade.some(({ pid }) => pid === p.pid),
			)!.tid,
	);

// Where a piece goes, in a trade of three teams or more: "SAC to DEN", and a
// menu to send it elsewhere.
const Destination = ({
	fromTid,
	name,
	onChange,
	tid,
	tids,
}: {
	fromTid: number;
	name: string;
	onChange?: (tid: number) => void;
	tid: number;
	tids: number[];
}) => {
	const { teamInfoCache } = useLocal(["teamInfoCache"]);
	const abbrev = (tid: number) => teamInfoCache[tid]?.abbrev;
	return (
		<div className="d-flex align-items-center mb-1 ms-2 text-body-secondary">
			{onChange ? (
				<>
					{abbrev(fromTid)} to
					<select
						className="form-select form-select-sm w-auto ms-1"
						aria-label={`Where ${name} goes`}
						value={tid}
						onChange={(event) => {
							onChange(Number.parseInt(event.target.value));
						}}
					>
						{tids
							.filter((tid) => tid !== fromTid)
							.map((tid) => (
								<option key={tid} value={tid}>
									{abbrev(tid)}
								</option>
							))}
					</select>
				</>
			) : (
				<>from {abbrev(fromTid)}</>
			)}
		</div>
	);
};

export const SummaryTeam = ({
	handleRemove,
	handleSend,
	hideFinanceInfo,
	hideTeamOvr,
	missingAssets,
	prevTeams,
	showInlinePlayerInfo,
	summary,
	t,
}: {
	// Trade proposals and saved trades include age/ratings/stats for each player, for showInlinePlayerInfo
	summary:
		| View<"trade">["summary"]
		| View<"tradeProposals">["ai"]["offers"][number]["summary"];
	handleRemove?: (fromTid: number, type: "player" | "pick", id: number) => void;
	handleSend?: (
		fromTid: number,
		type: "player" | "pick",
		id: number,
		toTid: number,
	) => void;
	hideFinanceInfo?: boolean;
	hideTeamOvr?: boolean;
	missingAssets?: MissingAsset[];
	showInlinePlayerInfo?: boolean;
	t: View<"trade">["summary"]["teams"][number];

	// Pass this if you want to show a diff compared to a prior version of this trade
	prevTeams?: TradeTeams;
}) => {
	const {
		challengeNoRatings,
		luxuryPayroll,
		luxuryTax,
		salaryCap,
		salaryCapType,
	} = useLocal([
		"challengeNoRatings",
		"luxuryPayroll",
		"luxuryTax",
		"salaryCap",
		"salaryCapType",
	]);

	const payrollColorCutoff =
		salaryCapType === "none" ? luxuryPayroll : salaryCap;

	const trade: readonly (SummaryPlayer | SummaryPlayerWithInfo)[] =
		t.gets.trade;

	const tids = summary.teams.map((t) => t.tid);
	const destination = (
		type: "player" | "pick",
		id: number,
		fromTid: number,
		name: string,
	) =>
		isMultiTeam(tids) ? (
			<Destination
				fromTid={fromTid}
				name={name}
				onChange={
					handleSend
						? (toTid) => {
								handleSend(fromTid, type, id, toTid);
							}
						: undefined
				}
				tid={t.tid}
				tids={tids}
			/>
		) : null;
	// (Not in the trade before)
	const isNew = (piece: "pids" | "dpids", id: number) =>
		prevTeams !== undefined &&
		!prevTeams.some((prevTeam) => prevTeam[piece].includes(id));

	return (
		<>
			<h4 className="fw-bold mb-1">{t.name} receive:</h4>
			<ul className="list-unstyled mb-0">
				{trade.map((p) => {
					return (
						<li key={p.pid}>
							<div className="d-flex">
								{isNew("pids", p.pid) ? <NewAssetIcon /> : null}
								<PlayerNameLabels
									pos={"ratings" in p ? p.ratings.pos : undefined}
									pid={p.pid}
									legacyName={p.name}
									hideFace
								/>
								<div className="ms-2">
									<ContractAmount p={p} /> / <ContractExp p={p} />
								</div>
								{handleRemove ? (
									<button
										type="button"
										className="btn-close ms-auto"
										title="Remove player from trade"
										onClick={() => {
											handleRemove(p.fromTid, "player", p.pid);
										}}
									/>
								) : undefined}
							</div>
							{destination("player", p.pid, p.fromTid, p.name)}
							{showInlinePlayerInfo && "age" in p ? (
								<div className="ms-2">
									{p.age} <span title="Years Old">yo</span>
									{!challengeNoRatings ? (
										<>
											, {p.ratings.ovr}/{p.ratings.pot}
										</>
									) : null}
									,{" "}
									{__SPORT === "basketball" ? (
										<>
											{" "}
											{helpers.roundStat(p.stats.pts, "pts")} pts,{" "}
											{helpers.roundStat(p.stats.trb, "trb")} trb,{" "}
											{helpers.roundStat(p.stats.ast, "ast")} ast
										</>
									) : (
										<>{p.stats.keyStats}</>
									)}
								</div>
							) : null}
						</li>
					);
				})}
				{orderBy(t.gets.picks, ["round", "pick", "season"]).map((pick) => (
					<li key={pick.dpid}>
						<div className="d-flex">
							{isNew("dpids", pick.dpid) ? <NewAssetIcon /> : null}
							<SafeHtml dirty={pick.desc} />
							{handleRemove ? (
								<button
									type="button"
									className="btn-close ms-auto"
									title="Remove pick from trade"
									onClick={() => {
										handleRemove(pick.fromTid, "pick", pick.dpid);
									}}
								/>
							) : undefined}
						</div>
						{destination("pick", pick.dpid, pick.fromTid, "this pick")}
					</li>
				))}
				{t.gets.trade.length > 0 ? (
					<li className="mt-1">
						{helpers.formatCurrency(t.gets.total, "M")} total
					</li>
				) : null}
				{t.gets.trade.length === 0 && t.gets.picks.length === 0 ? (
					<li>Nothing</li>
				) : null}
			</ul>
			{missingAssets && missingAssets.length > 0 ? (
				<div className="mt-1">
					<MissingAssets missingAssets={missingAssets} />
				</div>
			) : null}
			{!hideFinanceInfo || !hideTeamOvr ? (
				<ul className="list-unstyled mt-1">
					{!hideFinanceInfo ? (
						<li>
							Payroll after trade:{" "}
							<span
								className={
									t.payrollAfterTrade > payrollColorCutoff
										? "text-danger"
										: undefined
								}
							>
								{helpers.formatCurrency(t.payrollAfterTrade, "M")}
							</span>
						</li>
					) : null}
					{hideFinanceInfo ? null : salaryCapType !== "none" ? (
						<li>Salary cap: {helpers.formatCurrency(salaryCap / 1000, "M")}</li>
					) : luxuryTax !== 0 ? (
						<li>
							Luxury tax: {helpers.formatCurrency(luxuryPayroll / 1000, "M")}
						</li>
					) : null}
					{!hideFinanceInfo && t.tradeMood ? (
						<li>
							<TradeMoodLine
								mood={t.tradeMood}
								pids={t.trade.map((p) => p.pid)}
								tid={t.tid}
								toTids={getToTids(summary, t)}
							/>
						</li>
					) : null}
					{!challengeNoRatings && !hideTeamOvr ? (
						<li>
							Team ovr: <OvrChange before={t.ovrBefore} after={t.ovrAfter} />{" "}
							<OvrChangeHelp />
						</li>
					) : null}
				</ul>
			) : null}
		</>
	);
};

const Summary = ({
	handleSend,
	handleToggle,
	prevTeams,
	ref,
	summary,
}: Pick<View<"trade">, "summary"> & {
	handleSend: HandleSend;
	handleToggle: HandleToggle;
	ref?: Ref<HTMLDivElement>;

	// Pass this if you want to show a diff compared to a prior version of this trade
	prevTeams?: TradeTeams;
}) => {
	return (
		<div className="row trade-items mb-3" ref={ref}>
			{summary.teams.map((t, i) => (
				<div
					key={t.tid}
					className={clsx("col-md-12 col-6 d-flex flex-column", {
						"mb-md-3": i < summary.teams.length - 1,
						// (Two to a row on a phone)
						"mb-3": i < 2 && summary.teams.length > 2,
					})}
				>
					<SummaryTeam
						handleRemove={(fromTid, type, id) => {
							handleToggle(fromTid, type, "include", id);
						}}
						handleSend={handleSend}
						summary={summary}
						prevTeams={prevTeams}
						t={t}
					/>
				</div>
			))}
		</div>
	);
};

export default Summary;
