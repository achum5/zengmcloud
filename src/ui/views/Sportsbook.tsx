import {
	createContext,
	Fragment,
	useContext,
	useEffect,
	useState,
	type ReactNode,
} from "react";
import useTitleBar from "../hooks/useTitleBar.tsx";
import { helpers } from "../util/helpers.ts";
import { toWorker } from "../util/toWorker.ts";
import { realtimeUpdate } from "../util/realtimeUpdate.ts";
import type { View } from "../../common/types.ts";
import type { SportsbookTab } from "../../common/sportsbook.ts";
import type { SportsbookMarket } from "../../common/types.ts";
import { PHASE } from "../../common/constants.ts";
import { addDays, formatGameDate } from "../../common/calendarDates.ts";
import { useLocal } from "../util/local.ts";
import { TeamLogoInline } from "../components/TeamLogoInline.tsx";
import { SchoolRank } from "../components/SchoolRank.tsx";
import {
	BetSlipCard,
	OddsCell,
	useBetSlip,
	type Pick,
} from "../components/SportsbookBetSlip.tsx";
import {
	formatAmerican,
	formatSportsbookMoney,
	formatSportsbookMoneyFull,
	marketGid,
} from "../../common/sportsbook.ts";

// Surfaces: a raised panel for a bet/game, and a slightly stronger tone for the
// header strip on top of it. Everything on this page is built from these two so
// the board, the slips, and the futures cards read as one system.

// How each bet outcome is presented. Deliberately ONE signal per bet: the
// money is colored, and that is it. The previous version stated the result
// three times over - a colored stripe down the card, a colored badge, AND
// colored money - which is what made a list of bets read as a dashboard
// someone generated rather than a betting slip.
const RESULT_LABEL = {
	won: "Won",
	lost: "Lost",
	push: "Push",
	void: "Void",
	open: "Open",
} as const;

// A bet's stored label is built as "<title> — <sub>". Bets placed before those
// two halves were de-duplicated repeat the market name in both ("Tyson Chandler
// — Makes the All-Rookie Team — Makes the All-Rookie Team", "SA — Champion —
// Championship"), so collapse a segment that repeats - or is just a prefix of -
// the one beside it. Display-only; the stored label is left alone.
const cleanLabel = (label: string): string => {
	const out: string[] = [];
	for (const part of label.split(" — ")) {
		const prev = out.at(-1);
		if (prev !== undefined && prev.length >= 5) {
			if (prev === part || part.startsWith(prev)) {
				out[out.length - 1] = part;
				continue;
			}
			if (prev.startsWith(part)) {
				continue;
			}
		}
		out.push(part);
	}
	return out.join(" — ");
};

// The college book's schools (not in teamInfoCache): names and logos from
// the board.
type BookTeamInfo = View<"sportsbook">["board"]["teamInfo"];
export const BookTeams = createContext<BookTeamInfo>(undefined);

// A team's logo by tid. Module level (rather than defined inside the page) so
// it isn't re-created on every render, which would reset the image's state.
export const Logo = ({ tid, size = 20 }: { tid: number; size?: number }) => {
	const { teamInfoCache } = useLocal(["teamInfoCache"]);
	const schools = useContext(BookTeams);
	const t = schools?.[tid] ?? teamInfoCache[tid];
	return (
		<TeamLogoInline
			imgURL={t?.imgURL}
			imgURLSmall={(t as { imgURLSmall?: string } | undefined)?.imgURLSmall}
			size={size}
			includePlaceholderIfNoLogo
		/>
	);
};

const Sportsbook = ({
	board,
	wallet,
	balances,
	leagueBets,
	gameLinks,
	season,
	phase,
	tab,
	college,
}: View<"sportsbook">) => {
	useTitleBar({ title: "Sportsbook" });

	const { teamInfoCache } = useLocal(["teamInfoCache"]);
	// The college book's own names for its markets (collegeLines.ts).
	const names = board.names;
	const base = college
		? (["sportsbook", "college"] as const)
		: (["sportsbook"] as const);
	const playerHref = (pid: number) =>
		helpers.leagueUrl(college ? ["player", pid, "college"] : ["player", pid]);

	// The tab comes from the URL, not from component state, so the back button
	// and a reload land where you left off rather than resetting to Games.
	const setTab = (next: SportsbookTab) => {
		realtimeUpdate(
			[],
			helpers.leagueUrl(next === "games" ? base : [...base, "tab", next]),
		);
	};
	const [slipOpenMobile, setSlipOpenMobile] = useState(false);
	// The college book's conference markets, one conference at a time (your
	// school's first): ~30 of them would run the page on for screens.
	const confOptions = board.confNames
		? Object.entries(board.confNames)
				.map(([cid, name]) => ({ cid: Number(cid), name }))
				.filter(
					({ cid }) =>
						board.conferences.some((c) => c.cid === cid) ||
						board.divisions.some((d) => d.did === cid),
				)
				.sort((a, b) => a.name.localeCompare(b.name))
		: undefined;
	const [pickedCid, setPickedCid] = useState<number | undefined>();
	const shownCid = confOptions?.some(({ cid }) => cid === pickedCid)
		? pickedCid
		: confOptions?.some(({ cid }) => cid === board.teamInfo?.[wallet.tid]?.cid)
			? board.teamInfo?.[wallet.tid]?.cid
			: confOptions?.[0]?.cid;
	const slip = useBetSlip(wallet.tid, {
		allStarRosterSize: board.allStarRosterSize,
		allRookieSpots: board.allRookieSpots,
	});

	// Catch up any bet whose outcome is already known but that a missed hook
	// didn't settle (e.g. this device was offline when a phase change decided
	// an award). A real captured worker call - see worker/api/index.ts
	// sportsbookSettle - so a payout it produces actually publishes to a
	// synced room instead of only applying to this device's local cache.
	useEffect(() => {
		void toWorker("main", "sportsbookSettle", undefined);
	}, []);

	const infoOf = (tid: number) => board.teamInfo?.[tid] ?? teamInfoCache[tid];
	const teamName = (tid: number) => {
		const t = infoOf(tid);
		return t ? `${t.region} ${t.name}` : "?";
	};
	const teamAbbrev = (tid: number) => infoOf(tid)?.abbrev ?? "???";
	const teamLink = (tid: number, text: ReactNode) => (
		<a
			href={helpers.leagueUrl(["roster", `${teamAbbrev(tid)}_${tid}`])}
			className="text-truncate"
		>
			{text}
		</a>
	);

	const selectedKeys = slip.selectedKeys;
	const togglePick = (pick: Pick) => {
		// (Only someone coaching a school bets on the college book.)
		if (!wallet.canBet) {
			return;
		}
		slip.togglePick(pick);
		setSlipOpenMobile(true);
	};
	// Every pick the board offers right now, by key, filled in as the board is
	// drawn below - so the slip can tell a pick made before the board moved
	// (a price change, a game gone in) from one still on it as picked.
	const live = new Map<string, Pick>();
	const offer = (pick: Pick) => {
		live.set(pick.key, pick);
		return selectedKeys.has(pick.key);
	};

	const signed = (n: number) => (n === 0 ? "PK" : n > 0 ? `+${n}` : `${n}`);

	// (Drawn last, once every tab has filled in `live` - see below.)
	const betslip = () =>
		wallet.canBet ? (
			<BetSlipCard slip={slip} balance={wallet.balance} live={live} />
		) : (
			<div className="sb-panel p-3 text-body-secondary small">
				Coach a school to bet.
			</div>
		);

	const emptyState = (text: string) => (
		<div className="sb-panel p-4 text-center text-body-secondary">{text}</div>
	);

	// A titled panel used by the futures and awards boards.
	const boardCard = (title: ReactNode, body: ReactNode, key?: string) => (
		<div key={key} className="sb-panel h-100">
			<div className="sb-panel-head fw-bold">{title}</div>
			<div className="p-2">{body}</div>
		</div>
	);

	// One selectable line on a futures/awards board: label on the left, the odds
	// button pinned right. A flex row (not a table cell) so a long team or player
	// name truncates instead of pushing the price off screen.
	const marketRow = (
		key: string,
		label: ReactNode,
		odds: number,
		pick: () => Pick,
	) => {
		const pk = pick();
		return (
			<div
				key={key}
				className="d-flex align-items-center gap-2 px-1 py-1"
				style={{ minWidth: 0 }}
			>
				<div className="flex-grow-1 text-truncate" style={{ minWidth: 0 }}>
					{label}
				</div>
				<div className="flex-shrink-0" style={{ width: 78 }}>
					<OddsCell
						odds={odds}
						selected={offer(pk)}
						onClick={() => togglePick(pk)}
					/>
				</div>
			</div>
		);
	};

	// ---- Games -----------------------------------------------------------
	// Each game is its own panel with a three-column odds grid, so a full board
	// reads top-to-bottom on a phone instead of scrolling sideways off a table.
	const firstGame = board.games[0];
	const dayLabel = (day: number, date: string | undefined) => {
		if (day === firstGame?.day) {
			return "Today";
		}
		if (date !== undefined && firstGame?.date !== undefined) {
			return date === addDays(firstGame.date, 1)
				? "Tomorrow"
				: formatGameDate(date);
		}
		return day === firstGame!.day + 1 ? "Tomorrow" : `Day ${day}`;
	};
	const gameCard = (game: (typeof board.games)[number]) => {
		const sub = `${teamAbbrev(game.away.tid)} @ ${teamAbbrev(game.home.tid)}`;
		const rows = [
			{
				t: game.away,
				spreadLine: -game.spread.line,
				spreadOdds: game.spread.away,
				ml: game.moneyline.away,
				totKind: "over" as const,
				totOdds: game.total.over,
			},
			{
				t: game.home,
				spreadLine: game.spread.line,
				spreadOdds: game.spread.home,
				ml: game.moneyline.home,
				totKind: "under" as const,
				totOdds: game.total.under,
			},
		];
		return (
			<div key={game.gid} className="sb-panel mb-2">
				<div className="sb-panel-head d-flex align-items-center gap-2">
					<span className="small text-body-secondary text-truncate">{sub}</span>
					<a
						className="ms-auto small text-nowrap"
						href={helpers.leagueUrl(["sportsbook", "game", game.gid])}
					>
						Props
					</a>
				</div>
				<div className="p-2">
					<div
						style={{
							display: "grid",
							// Fixed odds columns, so a narrow screen shrinks the team
							// name (which truncates) and never the buttons.
							gridTemplateColumns: "minmax(0, 1fr) repeat(3, 74px)",
							gap: "4px",
							alignItems: "center",
						}}
					>
						<div />
						{["Spread", "Total", "Moneyline"].map((label) => (
							<div
								key={label}
								className="text-center text-body-secondary text-uppercase"
								style={{ fontSize: "0.68rem", letterSpacing: "0.03em" }}
							>
								{label}
							</div>
						))}

						{rows.map((r) => {
							const spreadPick: Pick = {
								key: `sp-${game.gid}-${r.t.tid}`,
								market: {
									type: "gameSpread",
									gid: game.gid,
									pickTid: r.t.tid,
									line: r.spreadLine,
								},
								odds: r.spreadOdds,
								title: `${teamAbbrev(r.t.tid)} ${signed(r.spreadLine)}`,
								sub,
							};
							const totPick: Pick = {
								key: `tot-${game.gid}-${r.totKind}`,
								market: {
									type: "gameTotal",
									gid: game.gid,
									side: r.totKind,
									line: game.total.line,
								},
								odds: r.totOdds,
								title: `${r.totKind === "over" ? "Over" : "Under"} ${game.total.line}`,
								sub,
							};
							const mlPick: Pick = {
								key: `ml-${game.gid}-${r.t.tid}`,
								market: {
									type: "gameMoneyline",
									gid: game.gid,
									pickTid: r.t.tid,
								},
								odds: r.ml,
								title: `${teamAbbrev(r.t.tid)} ML`,
								sub,
							};
							return (
								<Fragment key={r.t.tid}>
									<div
										className="d-flex align-items-center gap-2"
										style={{ minWidth: 0 }}
									>
										<Logo tid={r.t.tid} />
										<div className="lh-sm" style={{ minWidth: 0 }}>
											<div className="text-truncate">
												<SchoolRank className="me-1" tid={r.t.tid} />
												{teamLink(
													r.t.tid,
													<>
														{/* Full name where there's room; just the
														    nickname on a phone, where the header
														    strip already names the matchup - a
														    truncated "Denver Nug…" reads worse. */}
														<span className="d-none d-sm-inline">
															{r.t.region} {r.t.name}
														</span>
														<span className="d-sm-none">{r.t.name}</span>
													</>,
												)}
											</div>
											<div
												className="text-body-secondary text-truncate"
												style={{ fontSize: "0.75rem" }}
											>
												{r.t.won}-{r.t.lost}
												{r.t.ats ? ` · ${r.t.ats} ATS` : ""}
											</div>
										</div>
									</div>
									<OddsCell
										line={signed(r.spreadLine)}
										odds={r.spreadOdds}
										selected={offer(spreadPick)}
										onClick={() => togglePick(spreadPick)}
									/>
									<OddsCell
										line={`${r.totKind === "over" ? "O" : "U"} ${game.total.line}`}
										odds={r.totOdds}
										selected={offer(totPick)}
										onClick={() => togglePick(totPick)}
									/>
									<OddsCell
										odds={r.ml}
										selected={offer(mlPick)}
										onClick={() => togglePick(mlPick)}
									/>
								</Fragment>
							);
						})}
					</div>
				</div>
			</div>
		);
	};
	// Each game is its own panel with a three-column odds grid, so a full board
	// reads top-to-bottom on a phone instead of scrolling sideways off a table -
	// grouped under the day it's played.
	const gamesTab =
		board.games.length === 0 ? (
			emptyState("No upcoming games to bet on right now.")
		) : (
			<div>
				{[
					...board.games.reduce((byDay, game) => {
						byDay.set(game.day, [...(byDay.get(game.day) ?? []), game]);
						return byDay;
					}, new Map<number, typeof board.games>()),
				].map(([day, games]) => (
					<Fragment key={day}>
						<h2 className="sb-section-title">
							{dayLabel(day, games[0]!.date)}
						</h2>
						{games.map(gameCard)}
					</Fragment>
				))}
			</div>
		);

	// ---- Futures ---------------------------------------------------------
	const teamFuturesCard = (
		heading: string,
		rows: {
			tid: number;
			abbrev: string;
			region: string;
			name: string;
			americanOdds: number;
		}[],
		mk: (tid: number) => SportsbookMarket,
		keyPrefix: string,
	) =>
		boardCard(
			heading,
			<div style={{ maxHeight: 360, overflowY: "auto" }}>
				{rows.map((r) =>
					marketRow(
						`${keyPrefix}-${r.tid}`,
						<div
							className="d-flex align-items-center gap-2"
							style={{ minWidth: 0 }}
						>
							<Logo tid={r.tid} />
							<SchoolRank tid={r.tid} />
							{teamLink(r.tid, `${r.region} ${r.name}`)}
						</div>,
						r.americanOdds,
						() => ({
							key: `${keyPrefix}-${r.tid}`,
							market: mk(r.tid),
							// The market name lives in `sub`; keeping it out of `title`
							// stops the stored label repeating it twice.
							title: teamAbbrev(r.tid),
							odds: r.americanOdds,
							sub: heading,
						}),
					),
				)}
			</div>,
			keyPrefix,
		);

	const liveHoldNote = emptyState("Off the board while a game is live.");

	// (The college book's sit under its conference picker, by its tournament
	// winner.)
	const divisionCards = board.divisions
		.filter((div) => !confOptions || div.did === shownCid)
		.map((div) => (
			<div className="mb-3" key={div.did}>
				{teamFuturesCard(
					`${div.name} ${names?.divSuffix ?? "Winner"}`,
					div.teams,
					(tid) => ({ type: "div", pickTid: tid, did: div.did, season }),
					`div${div.did}`,
				)}
			</div>
		));

	const futuresTab = board.liveHold ? (
		liveHoldNote
	) : college &&
	  board.championship.length === 0 &&
	  board.conferences.length === 0 &&
	  board.winTotals.length === 0 ? (
		emptyState("Futures open when the college season starts.")
	) : (
		<div className="row g-3">
			<div className="col-xl-6">
				<div className="mb-3">
					{teamFuturesCard(
						names?.championship ?? "Championship",
						board.championship,
						(tid) => ({ type: "champion", pickTid: tid, season }),
						"champ",
					)}
				</div>
				{board.finalFour.length > 0 ? (
					<div className="mb-3">
						{teamFuturesCard(
							names?.finalFour ?? "Final Four",
							board.finalFour,
							(tid) => ({ type: "finalFour", pickTid: tid, season }),
							"ff",
						)}
					</div>
				) : null}
				{confOptions && confOptions.length > 0 ? (
					<select
						className="form-select form-select-sm mb-2"
						value={shownCid}
						onChange={(e) => setPickedCid(Number(e.target.value))}
					>
						{confOptions.map(({ cid, name }) => (
							<option key={cid} value={cid}>
								{name}
							</option>
						))}
					</select>
				) : null}
				{board.conferences
					.filter((conf) => !confOptions || conf.cid === shownCid)
					.map((conf) => (
						<div className="mb-3" key={conf.cid}>
							{teamFuturesCard(
								`${conf.name} ${names?.confSuffix ?? "Winner"}`,
								conf.teams,
								(tid) => ({
									type: "conf",
									pickTid: tid,
									cid: conf.cid,
									season,
								}),
								`conf${conf.cid}`,
							)}
						</div>
					))}
				{confOptions ? divisionCards : null}
			</div>
			<div className="col-xl-6">
				{board.winTotals.length > 0 ? (
					<div className="mb-3">
						{boardCard(
							college ? "Regular Season Win Totals" : "Season Win Totals",
							<div style={{ maxHeight: 420, overflowY: "auto" }}>
								{board.winTotals.map((t) => (
									<div
										key={t.tid}
										className="d-flex align-items-center gap-2 px-1 py-1"
									>
										<div
											className="d-flex align-items-center gap-2 flex-grow-1 text-truncate"
											style={{ minWidth: 0 }}
										>
											<Logo tid={t.tid} />
											<SchoolRank tid={t.tid} />
											{teamLink(t.tid, `${t.region} ${t.name}`)}
										</div>
										<div className="text-body-secondary flex-shrink-0 me-1">
											{t.line}
										</div>
										{(["over", "under"] as const).map((side) => {
											const key =
												side === "over" ? `wto-${t.tid}` : `wtu-${t.tid}`;
											const odds = side === "over" ? t.over : t.under;
											const pk: Pick = {
												key,
												market: {
													type: "winTotal",
													pickTid: t.tid,
													side,
													line: t.line,
													season,
												},
												odds,
												title: `${teamAbbrev(t.tid)} ${side === "over" ? "Over" : "Under"} ${t.line}`,
												sub: college ? "Regular season wins" : "Season wins",
											};
											return (
												<div
													key={side}
													className="flex-shrink-0"
													style={{ width: 74 }}
												>
													<OddsCell
														line={side === "over" ? "O" : "U"}
														odds={odds}
														selected={offer(pk)}
														onClick={() => togglePick(pk)}
													/>
												</div>
											);
										})}
									</div>
								))}
							</div>,
						)}
					</div>
				) : null}
				{confOptions ? null : divisionCards}
			</div>
		</div>
	);

	// ---- Awards ------------------------------------------------------------
	// A player-vs-a-role market ("will X win the trophy" / "will X make the
	// team"), as opposed to the team futures above. Shared shape for all of
	// them: single-winner races (MVP, etc.), the binary All-Star/All-Rookie
	// "makes it" props, and each tier of All-League/All-Defensive.
	const playerCandidateCard = (
		heading: string,
		candidates: {
			pid: number;
			name: string;
			tid: number;
			abbrev: string;
			americanOdds: number;
		}[],
		mk: (pid: number) => SportsbookMarket,
		keyPrefix: string,
	) => (
		<div key={keyPrefix} className="col-xl-4 col-lg-6">
			{boardCard(
				heading,
				candidates.length === 0 ? (
					<p className="text-body-secondary small mb-0 px-1 py-2">
						No candidates.
					</p>
				) : (
					<div style={{ maxHeight: 360, overflowY: "auto" }}>
						{candidates.map((c) =>
							marketRow(
								`${keyPrefix}-${c.pid}`,
								<>
									<a href={playerHref(c.pid)}>{c.name}</a>{" "}
									<span className="text-body-secondary small">
										{teamAbbrev(c.tid)}
									</span>
								</>,
								c.americanOdds,
								() => ({
									key: `${keyPrefix}-${c.pid}`,
									market: mk(c.pid),
									// `sub` carries the market name - see teamFuturesCard.
									title: c.name,
									odds: c.americanOdds,
									sub: heading,
								}),
							),
						)}
					</div>
				),
			)}
		</div>
	);

	const hasAnyAwardMarket =
		board.awards.length > 0 ||
		board.allStar.length > 0 ||
		board.allLeague.some((t) => t.candidates.length > 0) ||
		board.allDefensive.some((t) => t.candidates.length > 0) ||
		board.allRookie.length > 0;

	const awardsSection = (title: string, cards: ReactNode) => (
		<>
			<h2 className="h6 text-uppercase text-body-secondary mt-3 mb-2">
				{title}
			</h2>
			<div className="row g-3">{cards}</div>
		</>
	);

	const awardsTab = board.liveHold ? (
		liveHoldNote
	) : !hasAnyAwardMarket ? (
		emptyState(
			phase >= PHASE.PLAYOFFS
				? "Award futures are closed for the season — they lock when the regular season ends."
				: "No award futures available right now — check back once the season's underway.",
		)
	) : (
		<>
			{board.awards.length > 0
				? awardsSection(
						"Player Awards",
						board.awards.map((race) =>
							playerCandidateCard(
								race.name,
								race.candidates,
								(pid) => ({
									type: "award",
									award: race.award,
									pid,
									season,
								}),
								`aw-${race.award}`,
							),
						),
					)
				: null}

			{board.allStar.length > 0
				? awardsSection(
						"All-Star Team",
						playerCandidateCard(
							"Makes the All-Star Team",
							board.allStar,
							(pid) => ({ type: "allStarTeam", pid, season }),
							"as",
						),
					)
				: null}

			{board.allLeague.some((t) => t.candidates.length > 0)
				? awardsSection(
						names?.allLeague ?? "All-League Team",
						board.allLeague.map((t) =>
							playerCandidateCard(
								t.title,
								t.candidates,
								(pid) => ({
									type: "allLeagueTeam",
									pid,
									tier: t.tier as 1 | 2 | 3,
									season,
								}),
								`al-${t.tier}`,
							),
						),
					)
				: null}

			{board.allDefensive.some((t) => t.candidates.length > 0)
				? awardsSection(
						names?.allDefensive ?? "All-Defensive Team",
						board.allDefensive.map((t) =>
							playerCandidateCard(
								t.title,
								t.candidates,
								(pid) => ({
									type: "allDefensiveTeam",
									pid,
									tier: t.tier as 1 | 2 | 3,
									season,
								}),
								`ad-${t.tier}`,
							),
						),
					)
				: null}

			{board.allRookie.length > 0
				? awardsSection(
						names?.allRookie ?? "All-Rookie Team",
						playerCandidateCard(
							names?.allRookieCard ?? "Makes the All-Rookie Team",
							board.allRookie,
							(pid) => ({ type: "allRookieTeam", pid, season }),
							"ar",
						),
					)
				: null}
		</>
	);

	// ---- Bets --------------------------------------------------------------
	// The box score of the game a market is about, when it's been played (the
	// worker only sends links for played games, so open/future bets don't link).
	const boxScoreHref = (gid?: number) => {
		if (gid === undefined) {
			return undefined;
		}
		const link = gameLinks[gid];
		return link
			? helpers.leagueUrl(["game_log", link.abbrevTid, link.season, gid])
			: undefined;
	};

	// A small per-leg outcome mark (nothing while the leg is still open).
	const legMark = (r?: string) =>
		r === "won" ? (
			<span className="text-success fw-bold flex-shrink-0">✓</span>
		) : r === "lost" ? (
			<span className="text-danger fw-bold flex-shrink-0">✗</span>
		) : r === "push" || r === "void" ? (
			<span className="badge text-bg-secondary flex-shrink-0">
				{r === "push" ? "Push" : "Void"}
			</span>
		) : null;

	// One bet as a LIST ROW rather than a floating card. A settled slip is a
	// ledger entry: label, price, outcome. Rows separated by a hairline (the
	// same treatment the app's tables use) scan far better down a long history
	// than a stack of rounded panels with their own drop shadows.
	const BetRow = ({ bet }: { bet: (typeof wallet.bets)[number] }) => {
		const result = (bet.result ?? "open") as keyof typeof RESULT_LABEL;
		const legs = bet.legs ?? [];
		const href = boxScoreHref(marketGid(bet.market));
		const title = cleanLabel(bet.label);

		// The one colored thing in the row. Everything else stays body-colored,
		// so the eye goes to the money instead of to decoration.
		let money: ReactNode;
		if (result === "open") {
			money = (
				<>
					{formatSportsbookMoney(bet.stake)} to win{" "}
					{formatSportsbookMoney(bet.stake * (bet.decimalOdds - 1))}
				</>
			);
		} else if (result === "won") {
			money = (
				<span className="text-success">
					Won · paid {formatSportsbookMoney(bet.stake * bet.decimalOdds)}
				</span>
			);
		} else if (result === "lost") {
			money = <span className="text-danger">Lost</span>;
		} else {
			money = (
				<span className="text-body-secondary">
					{RESULT_LABEL[result]} · {formatSportsbookMoney(bet.stake)} refunded
				</span>
			);
		}

		return (
			<div className="sb-bet-row">
				<div className="d-flex align-items-baseline gap-2">
					<div className="flex-grow-1" style={{ minWidth: 0 }}>
						{href && legs.length === 0 ? (
							<a className="sb-bet-title" href={href}>
								{title}
							</a>
						) : (
							<span className="sb-bet-title">{title}</span>
						)}
					</div>
					<div className="sb-odds flex-shrink-0">
						{formatAmerican(bet.americanOdds)}
					</div>
				</div>

				{legs.length > 0 ? (
					<div className="mt-1">
						{legs.map((leg, i) => {
							const legHref = boxScoreHref(marketGid(leg.market));
							return (
								<div
									key={i}
									className="d-flex align-items-baseline gap-2 small text-body-secondary"
									style={{ minWidth: 0 }}
								>
									<span className="sb-odds flex-shrink-0">
										{formatAmerican(leg.americanOdds)}
									</span>
									<span className="flex-grow-1" style={{ minWidth: 0 }}>
										{legHref ? (
											<a className="sb-bet-title" href={legHref}>
												{cleanLabel(leg.label)}
											</a>
										) : (
											cleanLabel(leg.label)
										)}
									</span>
									{legMark(leg.result)}
								</div>
							);
						})}
					</div>
				) : null}

				<div className="d-flex align-items-baseline gap-2 small mt-1">
					<span className="text-body-secondary">
						{formatSportsbookMoney(bet.stake)} at{" "}
						{formatAmerican(bet.americanOdds)} · #{bet.betID}
					</span>
					<span className="ms-auto fw-medium text-nowrap">{money}</span>
				</div>
			</div>
		);
	};

	const betList = (bets: typeof wallet.bets, empty: string) =>
		bets.length === 0 ? (
			<p className="text-body-secondary">{empty}</p>
		) : (
			<div className="sb-list" style={{ maxWidth: 680 }}>
				{bets.map((bet) => (
					<BetRow key={`${bet.betID}-${bet.result ?? "open"}`} bet={bet} />
				))}
			</div>
		);

	const myBetsTab = (
		<>
			<h2 className="sb-section-title">
				Open bets
				{wallet.bets.length > 0 ? (
					<span className="text-body-secondary fw-normal">
						{" "}
						{wallet.bets.length}
					</span>
				) : null}
			</h2>
			{betList(wallet.bets, "No open bets.")}

			<h2 className="sb-section-title mt-4">Settled</h2>
			{betList(wallet.history, "Nothing settled yet.")}
		</>
	);

	// Every user team's slips - league-mates can see what each other has riding.
	const leagueBetsTab = (
		<div style={{ maxWidth: 680 }}>
			{leagueBets.map((team) => (
				<div key={team.tid} className="sb-panel mb-3">
					<div className="sb-panel-head d-flex align-items-center gap-2">
						<Logo tid={team.tid} size={20} />
						<span className="fw-bold text-truncate">{teamName(team.tid)}</span>
						{team.tid === wallet.tid ? (
							<span className="badge text-bg-primary">You</span>
						) : null}
						<span className="ms-auto text-body-secondary text-nowrap">
							{formatSportsbookMoneyFull(team.balance)}
						</span>
					</div>
					{team.open.length === 0 && team.settled.length === 0 ? (
						<p className="text-body-secondary small mb-0 px-3 py-2">
							No bets yet.
						</p>
					) : (
						[...team.open, ...team.settled].map((bet) => (
							<BetRow key={`${bet.betID}-${bet.result ?? "open"}`} bet={bet} />
						))
					)}
				</div>
			))}
		</div>
	);

	// ---- Header ------------------------------------------------------------
	// A quick read on how the book is treating you: what's still live, and how
	// the settled slips have gone.
	const atRisk = wallet.bets.reduce((sum, bet) => sum + bet.stake, 0);
	const settledWon = wallet.history.filter((b) => b.result === "won").length;
	const settledLost = wallet.history.filter((b) => b.result === "lost").length;
	const net = wallet.history.reduce((sum, bet) => {
		if (bet.result === "won") {
			return sum + bet.stake * (bet.decimalOdds - 1);
		}
		if (bet.result === "lost") {
			return sum - bet.stake;
		}
		return sum;
	}, 0);

	const showHeader = wallet.canBet || balances.length > 0;
	return (
		<BookTeams.Provider value={board.teamInfo}>
			{showHeader ? (
				<div className="sb-panel p-3 mb-3">
					{wallet.canBet ? (
						<div className="d-flex align-items-center gap-3 flex-wrap">
							<Logo tid={wallet.tid} size={32} />
							<div style={{ minWidth: 0 }}>
								<div className="text-body-secondary small lh-1 text-truncate">
									{teamName(wallet.tid)}
								</div>
								<div className="fs-3 fw-bold lh-1 mt-1">
									{formatSportsbookMoneyFull(wallet.balance)}
								</div>
							</div>
							<div className="ms-sm-auto small text-body-secondary">
								{wallet.bets.length > 0 ? (
									<div>
										{wallet.bets.length}{" "}
										{helpers.plural("open bet", wallet.bets.length)} ·{" "}
										{formatSportsbookMoney(atRisk)} at risk
									</div>
								) : null}
								{settledWon + settledLost > 0 ? (
									<div title="Your most recent settled bets">
										{settledWon}-{settledLost} settled ·{" "}
										<span
											className={
												net > 0
													? "text-success"
													: net < 0
														? "text-danger"
														: undefined
											}
										>
											{net >= 0 ? "+" : "−"}
											{formatSportsbookMoney(Math.abs(net))}
										</span>
									</div>
								) : null}
							</div>
						</div>
					) : null}
					{balances.length > (wallet.canBet ? 1 : 0) ? (
						<div className="d-flex flex-wrap gap-2 mt-3">
							{balances.map((b) => (
								<span
									key={b.tid}
									className={`badge d-inline-flex align-items-center gap-1 ${b.tid === wallet.tid ? "text-bg-primary" : "text-bg-secondary"}`}
									style={{ fontWeight: 400 }}
									title={teamName(b.tid)}
								>
									<Logo tid={b.tid} size={14} />
									{teamAbbrev(b.tid)} {formatSportsbookMoneyFull(b.balance)}
								</span>
							))}
						</div>
					) : null}
				</div>
			) : null}

			<ul className="nav nav-tabs mb-3 flex-nowrap overflow-x-auto">
				{(
					[
						["games", "Games"],
						["futures", "Futures"],
						["awards", "Awards"],
						[
							"mybets",
							`My Bets${wallet.bets.length > 0 ? ` (${wallet.bets.length})` : ""}`,
						],
						["leaguebets", "League Bets"],
					] as const
				)
					.filter(([key]) => wallet.canBet || key !== "mybets")
					.map(([key, label]) => (
						<li className="nav-item" key={key}>
							<a
								className={`nav-link text-nowrap ${tab === key ? "active" : ""}`}
								href={helpers.leagueUrl(
									key === "games" ? base : [...base, "tab", key],
								)}
								onClick={(event) => {
									event.preventDefault();
									setTab(key);
								}}
							>
								{label}
							</a>
						</li>
					))}
			</ul>

			<div className="row">
				<div className="col-lg-8 col-xl-9">
					{tab === "games"
						? gamesTab
						: tab === "futures"
							? futuresTab
							: tab === "awards"
								? awardsTab
								: tab === "leaguebets"
									? leagueBetsTab
									: myBetsTab}
				</div>
				<div className="col-lg-4 col-xl-3 d-none d-lg-block">
					<div className="position-sticky" style={{ top: "1rem" }}>
						{betslip()}
					</div>
				</div>
			</div>

			{slip.picks.length > 0 ? (
				<div
					className="d-lg-none position-fixed start-0 end-0 bottom-0 p-2"
					style={{ zIndex: 1030 }}
				>
					{slipOpenMobile ? (
						<div className="mx-auto" style={{ maxWidth: 520 }}>
							{betslip()}
							<button
								className="btn btn-sm btn-secondary w-100 mt-1"
								onClick={() => setSlipOpenMobile(false)}
							>
								Hide slip
							</button>
						</div>
					) : (
						<button
							className="btn btn-primary w-100 shadow"
							onClick={() => setSlipOpenMobile(true)}
						>
							Bet Slip ({slip.picks.length}) ·{" "}
							{slip.totalStake > 0
								? `${formatSportsbookMoney(slip.totalStake)} to win ${formatSportsbookMoney(slip.totalPayout - slip.totalStake)}`
								: "add stake"}
						</button>
					)}
				</div>
			) : null}

			<p className="text-body-secondary small mt-3">
				Play money — completely separate from the real game. Every preseason
				each {college ? "school" : "team"} gets{" "}
				{formatSportsbookMoney(1_000_000)} more.
			</p>
		</BookTeams.Provider>
	);
};

export default Sportsbook;
