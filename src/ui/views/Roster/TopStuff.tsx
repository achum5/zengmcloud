import { useCoarseRatingsHere } from "../../util/coarseLevel.ts";
import { ConfLogoAndName } from "../../components/ConfLogoAndName.tsx";
import { useState, type CSSProperties, type ReactNode } from "react";
import { ClickPopover } from "../../components/ClickPopover.tsx";
import { RecordAndPlayoffs } from "../../components/RecordAndPlayoffs.tsx";
import { helpers } from "../../util/helpers.ts";
import { toWorker } from "../../util/toWorker.ts";
import InstructionsAndSortButtons, {
	RosterTools,
} from "./InstructionsAndSortButtons.tsx";
import PlayThroughInjurySliders, {
	PlayThroughInjuriesMenu,
} from "./PlayThroughInjuriesSliders.tsx";
import RestInGarbageTime from "./RestInGarbageTime.tsx";
import { type LocalStateUI, type View } from "../../../common/types.ts";
import Note from "../Player/Note.tsx";
import { buildTeamSeasonRecapLinks } from "../../util/linkifyRecap.ts";
import { PlusMinus } from "../../components/PlusMinus.tsx";
import { useLocal } from "../../util/local.ts";
import { collegeBrandName } from "../../../common/collegeBrands.ts";
import { hardCapForTid } from "../../../common/getHardCap.ts";
import { MoreTeamInfo } from "./MoreTeamInfo.tsx";
import { getTeamMov } from "../../components/MovOrDiff.tsx";
import { TeamDayScene } from "../../components/TeamDay.tsx";

const fontSizeLarger = { fontSize: "larger" };

// (plain: today's rating only, no button to flip it - a quick look's, see
// LinkPreview.)
export const TeamRating = ({
	ovr,
	ovrCurrent,
	plain,
	tid,
}: {
	ovr: number;
	ovrCurrent: number;
	plain?: boolean;
	// Whose rating: this device's own team's reads exact with its players.
	tid: number;
}) => {
	// (By the page's side: a school's roster is the college side.)
	const hideRatingsOnesDigit = useCoarseRatingsHere(tid);
	const [showCurrent, setShowCurrent] = useState(true);

	// Coarse ratings: floor the team rating to the tens digit and show it out of
	// 10 to match how player ratings are displayed.
	const coarse = (value: number) =>
		hideRatingsOnesDigit ? Math.floor(value / 10) : value;
	const denom = hideRatingsOnesDigit ? "10" : "100";
	const ovrC = coarse(ovr);
	const ovrCurrentC = coarse(ovrCurrent);

	if (ovrC === ovrCurrentC) {
		return `${ovrC}/${denom}`;
	}
	if (plain) {
		return (
			<span title="Current rating, including injuries">
				<span className="text-danger">{ovrCurrentC}</span>/{denom}
			</span>
		);
	}

	const title = showCurrent
		? "Current rating, including injuries"
		: "Rating when healthy";
	const rating = showCurrent ? ovrCurrentC : ovrC;
	const className = showCurrent ? "text-danger" : undefined;

	return (
		<>
			<button
				type="button"
				className="btn btn-link p-0 border-0 align-baseline"
				title={title}
				onClick={() => setShowCurrent(!showCurrent)}
			>
				<span className={className}>{rating}</span>/{denom}
			</button>
		</>
	);
};

const PayrollAndPenalties = ({
	isCurrentSeason,
	luxuryPayroll,
	luxuryTaxAmount,
	minPayroll,
	minPayrollAmount,
	payroll,
}: {
	isCurrentSeason: boolean;
} & Pick<View<"roster">, "luxuryTaxAmount" | "minPayrollAmount" | "payroll"> &
	Pick<LocalStateUI, "luxuryPayroll" | "minPayroll">) => {
	const payrollString = helpers.formatCurrency(payroll ?? 0, "M");

	if (luxuryTaxAmount === undefined || minPayrollAmount === undefined) {
		return payrollString;
	}

	if (luxuryTaxAmount === 0 && minPayrollAmount === 0) {
		return payrollString;
	}

	return (
		<ClickPopover
			renderTarget={({ onClick }) => (
				<button
					onClick={onClick}
					className="btn btn-link p-0 border-0 align-baseline text-danger"
				>
					{payrollString}
				</button>
			)}
		>
			{isCurrentSeason ? (
				<>
					{luxuryTaxAmount > 0 ? (
						<p>
							Payroll is over the luxury tax limit of{" "}
							{helpers.formatCurrency(luxuryPayroll, "M")}. Projected penalty:{" "}
							<span className="text-danger">
								{helpers.formatCurrency(luxuryTaxAmount, "M")}
							</span>
						</p>
					) : null}
					{minPayrollAmount > 0 ? (
						<p>
							Payroll is under the minimum payroll limit of{" "}
							{helpers.formatCurrency(minPayroll, "M")}. Projected penalty:{" "}
							<span className="text-danger">
								{helpers.formatCurrency(minPayrollAmount, "M")}
							</span>
						</p>
					) : null}
				</>
			) : (
				<>
					{luxuryTaxAmount > 0 ? (
						<p>
							Luxury tax paid:{" "}
							<span className="text-danger">
								{helpers.formatCurrency(luxuryTaxAmount, "M")}
							</span>
						</p>
					) : null}
					{minPayrollAmount > 0 ? (
						<p>
							Minimum payroll tax paid:{" "}
							<span className="text-danger">
								{helpers.formatCurrency(minPayrollAmount, "M")}
							</span>
						</p>
					) : null}
				</>
			)}
		</ClickPopover>
	);
};

const TopStuff = ({
	collegeInfo,
	conf,
	currentSeason,
	depthChart,
	editable,
	luxuryTaxAmount,
	minPayrollAmount,
	moreInfo,
	openRosterSpots,
	payroll,
	players,
	playoffsByConf,
	profit,
	school,
	season,
	showTradeFor,
	showTradingBlock,
	t,
	teamOvr,
	tid,
	usePts,
	compact,
}: Pick<
	View<"roster">,
	| "collegeInfo"
	| "conf"
	| "editable"
	| "luxuryTaxAmount"
	| "minPayrollAmount"
	| "moreInfo"
	| "payroll"
	| "players"
	| "playoffsByConf"
	| "season"
	| "showTradeFor"
	| "showTradingBlock"
	| "t"
	| "teamOvr"
	| "tid"
	| "usePts"
> & {
	currentSeason: number;
	depthChart?: ReactNode;
	openRosterSpots: number;
	profit: number;
	// A school on the college level: nothing about money, no 3D team day.
	school?: boolean;
	// (The refreshed look: its buttons, "Keep auto sorted" and Play Through
	// Injuries on one row; no empty team note, no drag help.)
	compact?: boolean;
}) => {
	// (A school's coach sets them as a team's GM does.)
	const showInjuries = showTradingBlock || (!!school && editable);
	const {
		college,
		budget,
		godMode,
		hardCapAmount,
		hardCapTids,
		hardCapUseLuxuryTax,
		luxuryPayroll,
		minPayroll,
		salaryCap,
		salaryCapType,
		teamInfoCache,
		userTid,
		collegeBrands,
	} = useLocal([
		"budget",
		"collegeBrands",
		"college",
		"godMode",
		"hardCapAmount",
		"hardCapTids",
		"hardCapUseLuxuryTax",
		"luxuryPayroll",
		"minPayroll",
		"salaryCap",
		"salaryCapType",
		"teamInfoCache",
		"userTid",
	]);

	const hardCap = hardCapForTid(tid, {
		hardCapAmount,
		hardCapTids,
		hardCapUseLuxuryTax,
		luxuryPayroll,
	});

	const logoStyle: CSSProperties = {
		margin: "0.25rem 1rem 0 0",
	};
	if (t.seasonAttrs.imgURL) {
		logoStyle.display = "inline";
		logoStyle.backgroundImage = `url('${t.seasonAttrs.imgURL}')`;
	}

	const recordAndPlayoffs =
		t.seasonAttrs !== undefined ? (
			<>
				Record:{" "}
				<RecordAndPlayoffs
					// (A school's: the college standings and tournament.)
					college={school}
					cid={t.seasonAttrs.cid}
					season={season}
					won={t.seasonAttrs.won}
					lost={t.seasonAttrs.lost}
					otl={t.seasonAttrs.otl}
					tied={t.seasonAttrs.tied}
					wonConf={t.seasonAttrs.wonConf}
					lostConf={t.seasonAttrs.lostConf}
					roundsWonText={t.roundsWonText}
					roundsWonPage={t.roundsWonPage}
					option="noSeason"
				/>
			</>
		) : (
			"Season not found"
		);

	const marginOfVictory = getTeamMov(t.stats);

	const isCurrentSeason = season === currentSeason;

	const info = (
		<>
			<div>
				<div style={fontSizeLarger}>{recordAndPlayoffs}</div>
				{t.rank !== undefined ? (
					<div>
						{helpers.ordinal(t.rank)} in{" "}
						{playoffsByConf ? (
							conf ? (
								<ConfLogoAndName conf={conf} size={18} />
							) : (
								"conference"
							)
						) : (
							"league"
						)}
						{t.gb > 0 || (t.gb === 0 && t.rank > 1) ? (
							<>
								, {t.gb}{" "}
								{usePts ? (
									<span title="Points Back">PB</span>
								) : (
									<span title="Games Back">GB</span>
								)}
							</>
						) : (
							<>
								, {-t.gb}{" "}
								{usePts ? (
									<span title="Points Ahead">PA</span>
								) : (
									<span title="Games Ahead">GA</span>
								)}
							</>
						)}
					</div>
				) : null}
				{teamOvr.type === "current" ? (
					<div>
						Team rating:{" "}
						<TeamRating ovr={t.ovr} ovrCurrent={t.ovrCurrent} tid={tid} />
					</div>
				) : null}
				{/* "Team Ratings Delay": an older rating stands in for the one
		    being withheld, and says which year it is from - unlabelled it
		    would read as the current one. */}
				{teamOvr.type === "delayed" && t.ovrDelayed !== undefined ? (
					<div>
						Team rating ({teamOvr.season}): {t.ovrDelayed}
					</div>
				) : null}
				<div className="d-flex gap-3">
					<div>
						<span title="Average margin of victory">MOV</span>:{" "}
						<PlusMinus>{marginOfVictory}</PlusMinus>
					</div>
					<div>
						<span title="Average age, weighted by minutes played">Age</span>:{" "}
						{t.seasonAttrs.avgAge?.toFixed(1)}
					</div>
				</div>
				<MoreTeamInfo info={moreInfo} season={season} />
			</div>

			{isCurrentSeason ? (
				<div className="mt-3">{openRosterSpots} open roster spots</div>
			) : null}
			{payroll !== undefined && (college || school) ? (
				<div>NIL payroll: {helpers.formatCurrency(payroll / 1000, "M")}</div>
			) : null}
			{collegeInfo?.top25Rank !== undefined ? (
				<div>
					{isCurrentSeason ? (
						<a href={helpers.leagueUrl(["top_25"])}>
							{collegeBrandName(collegeBrands, "top25")}
						</a>
					) : (
						collegeBrandName(collegeBrands, "top25")
					)}
					: #{collegeInfo.top25Rank}
				</div>
			) : null}
			{collegeInfo?.effRanks ? (
				<div>
					<a href={helpers.leagueUrl(["power_rankings", season, "college"])}>
						{collegeBrandName(collegeBrands, "efficiencyRatings")}
					</a>
					: #{collegeInfo.effRanks.em} · AdjO #{collegeInfo.effRanks.o} · AdjD #
					{collegeInfo.effRanks.d}
				</div>
			) : null}
			{collegeInfo ? (
				<div>
					Prestige: {collegeInfo.prestige}
					{collegeInfo.coachExp !== undefined
						? ` · Your contract thru ${collegeInfo.coachExp}`
						: null}
				</div>
			) : null}
			{payroll !== undefined && !college && !school ? (
				<div>
					{isCurrentSeason ? "Payroll" : "End of season payroll"}:{" "}
					<PayrollAndPenalties
						isCurrentSeason={isCurrentSeason}
						luxuryPayroll={luxuryPayroll / 1000}
						luxuryTaxAmount={
							luxuryTaxAmount !== undefined ? luxuryTaxAmount / 1000 : undefined
						}
						minPayroll={minPayroll / 1000}
						minPayrollAmount={
							minPayrollAmount !== undefined
								? minPayrollAmount / 1000
								: undefined
						}
						payroll={payroll / 1000}
					/>
				</div>
			) : null}
			{isCurrentSeason && salaryCapType !== "none" && !school ? (
				<div>Salary cap: {helpers.formatCurrency(salaryCap / 1000, "M")}</div>
			) : null}
			{isCurrentSeason && Number.isFinite(hardCap) && !school ? (
				<div>Hard cap: {helpers.formatCurrency(hardCap / 1000, "M")}</div>
			) : null}
			{isCurrentSeason && budget && !school ? (
				<div>Profit: {helpers.formatCurrency(profit, "M")}</div>
			) : null}
		</>
	);

	const side = (
		<>
			{godMode && tid !== userTid && !school ? (
				<div>
					<button
						className="btn btn-god-mode"
						onClick={async () => {
							await toWorker("main", "takeControlTeam", tid);
						}}
					>
						Take control of this team
					</button>
				</div>
			) : null}
			{/* (The refreshed look's are with the roster's buttons - see
			    RosterTools.) */}
			{showInjuries && !compact ? (
				<div>
					<PlayThroughInjurySliders key={tid} t={t} />
					<div className="mt-3">
						<RestInGarbageTime t={t} />
					</div>
				</div>
			) : null}
		</>
	);

	// What the team is doing today, in 3D (see TeamDay.tsx): in the blank
	// the top of the roster leaves at its right, moving nothing.
	const teamDay =
		__SPORT === "basketball" && isCurrentSeason && !school ? (
			<TeamDayScene tid={tid} />
		) : null;

	return (
		<>
			{t.name !== t.seasonAttrs.name || t.region !== t.seasonAttrs.region ? (
				<h3>
					{t.seasonAttrs.region} {t.seasonAttrs.name}
				</h3>
			) : null}
			{compact ? (
				// (The refreshed look: the roster's buttons under the logo on a
				// phone, to the right of the team's info on a wider screen - see
				// .roster-top.)
				<div className="roster-top-box mb-3">
					<div className="roster-top">
						<div
							className="team-picture roster-top-logo"
							style={{ ...logoStyle, margin: "0.25rem 0 0" }}
						/>
						<div className="roster-top-info">{info}</div>
						<RosterTools
							keepRosterSorted={t.keepRosterSorted}
							editable={editable}
							tid={tid}
							injuries={
								showInjuries ? (
									<>
										<PlayThroughInjuriesMenu key={tid} t={t} />
										<div className="d-none d-md-block">
											<RestInGarbageTime t={t} compact />
										</div>
									</>
								) : undefined
							}
						/>
						{showInjuries ? (
							<div className="roster-top-rest d-md-none">
								<RestInGarbageTime t={t} compact />
							</div>
						) : null}
						{isCurrentSeason ? (
							<div className="roster-top-side">{side}</div>
						) : null}
						{teamDay}
					</div>
				</div>
			) : (
				<div
					className="d-flex flex-wrap mb-3"
					style={{
						gap: "1rem 6rem",
						position: "relative",
					}}
				>
					<div className="d-flex">
						<div className="team-picture roster-logo" style={logoStyle} />
						<div>{info}</div>
					</div>
					<div
						className="d-flex flex-wrap"
						style={{
							gap: "1rem 3rem",
						}}
					>
						{isCurrentSeason ? side : null}
					</div>
					{teamDay}
				</div>
			)}
			{depthChart}
			{compact ? null : (
				<InstructionsAndSortButtons
					keepRosterSorted={t.keepRosterSorted}
					editable={editable}
					tid={tid}
				/>
			)}

			{compact && !t.seasonAttrs.note ? null : (
				<div className="mb-3">
					<Note
						key={JSON.stringify([tid, season])}
						note={t.seasonAttrs.note}
						info={{
							type: "teamSeason",
							tid,
							season,
						}}
						autoLink={buildTeamSeasonRecapLinks({
							season,
							players,
							teamInfoCache,
							tid,
						})}
					/>
				</div>
			)}

			{editable && compact ? null : editable ? (
				<div className="mb-3">
					Click or drag row handles to move players between the starting lineup{" "}
					<span className="table-info legend-square" /> and the bench{" "}
					<span className="table-secondary legend-square" />.
				</div>
			) : season !== currentSeason ? (
				<div className="mb-3">
					Players still on this team are{" "}
					<span className="text-info">highlighted in blue</span>. Players in the
					Hall of Fame are{" "}
					<span className="text-danger">highlighted in red</span>.
				</div>
			) : null}
		</>
	);
};

export default TopStuff;
