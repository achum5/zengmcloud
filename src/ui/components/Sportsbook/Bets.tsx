import clsx from "clsx";
import { Fragment } from "react";
import {
	decimalToAmerican,
	formatAmerican,
	formatSportsbookMoney,
	formatSportsbookMoneyFull,
	marketGid,
} from "../../../common/sportsbook.ts";
import {
	groupDecimalOdds,
	isSameGame,
	parlayGroups,
	parlayName,
} from "../../../common/sameGameParlay.ts";
import { statusLines } from "../../../common/liveGameStatus.ts";
import type { View } from "../../../common/types.ts";
import { useLiveGame } from "../../hooks/useLiveGames.ts";
import { helpers } from "../../util/helpers.ts";
import { TeamLogo, useBarStyle, useBookTeams } from "./bookTeams.tsx";
import { bookGameUrl } from "./BetLink.tsx";

// BETS PLACED, a ledger: what was bet on what, at what price, what it cost and
// what it pays, and how it came out.

type BookView = View<"sportsbook">;
export type Bet = BookView["wallet"]["bets"][number];
type GameLinks = BookView["gameLinks"];

// A bet's stored label is "<title> — <sub>". Bets placed before those two
// halves were told apart repeat the market in both ("SA — Champion —
// Championship"): a part that repeats, or only starts, the one beside it is
// left out. (On screen only; the bet keeps its label.)
export const labelParts = (label: string): [string, string] => {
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
	return [out[0] ?? "", out.slice(1).join(", ")];
};

const RESULTS = {
	won: "Won",
	lost: "Lost",
	push: "Push",
	void: "Void",
} as const;

// (Its game is on: how it stands.)
const LiveNow = ({ gid }: { gid: number }) => {
	const { teamOf } = useBookTeams();
	const game = useLiveGame(gid);
	if (!game?.tids || !game.score) {
		return null;
	}
	const [home, away] = game.tids;
	const { pts } = game.score;
	return (
		<span className="sb-bet-live">
			<b className="sb-live">{statusLines(game).join(" ")}</b>{" "}
			{teamOf(away)?.abbrev} {pts[1]}, {teamOf(home)?.abbrev} {pts[0]}
		</span>
	);
};

const What = ({
	className,
	label,
	links,
	market,
}: {
	className?: string;
	label: string;
	links: GameLinks;
	market: Bet["market"];
}) => {
	const [title, sub] = labelParts(label);
	const gid = marketGid(market);
	const live = useLiveGame(gid) !== undefined;
	const played = gid === undefined ? undefined : links[gid];
	// Its box score once it's been played, till then its page in the book.
	const href =
		gid === undefined
			? undefined
			: played
				? helpers.leagueUrl(["game_log", played.abbrevTid, played.season, gid])
				: bookGameUrl(gid);
	return (
		<div className={clsx("sb-bet-what", className)}>
			{href ? <a href={href}>{title}</a> : <b>{title}</b>}
			<span>
				{live && gid !== undefined ? <LiveNow gid={gid} /> : sub || null}
			</span>
		</div>
	);
};

const LegResult = ({ result }: { result: string | undefined }) =>
	result === "won" ? (
		<b className="text-success">Won</b>
	) : result === "lost" ? (
		<b className="text-danger">Lost</b>
	) : result === undefined ? null : (
		<span>{RESULTS[result as keyof typeof RESULTS]}</span>
	);

// A parlay's legs. A game's go together, at what they pay together: over them,
// unless they're the whole ticket.
const Legs = ({ bet, links }: { bet: Bet; links: GameLinks }) => {
	const legs = bet.legs ?? [];
	const priced = legs.map(({ americanOdds, market }) => ({
		americanOdds,
		gid: marketGid(market),
	}));
	const whole = isSameGame(priced);
	return parlayGroups(priced).map((group) => (
		<Fragment key={group[0]}>
			{group.length > 1 && !whole ? (
				<div className="sb-leg">
					<b className="sb-bet-what">Same game</b>
					<span className="sb-bet-odds">
						{formatAmerican(
							decimalToAmerican(groupDecimalOdds(priced, group, bet.links)),
						)}
					</span>
				</div>
			) : null}
			{group.map((i) => {
				const leg = legs[i]!;
				return (
					<div key={i} className="sb-leg">
						<What label={leg.label} links={links} market={leg.market} />
						<span className="sb-bet-odds">
							{group.length > 1 ? null : formatAmerican(leg.americanOdds)}
						</span>
						<span className="sb-leg-result">
							<LegResult result={leg.result} />
						</span>
					</div>
				);
			})}
		</Fragment>
	));
};

const BetRow = ({ bet, links }: { bet: Bet; links: GameLinks }) => {
	const { result } = bet;
	const pays =
		result === "lost"
			? 0
			: result === "push" || result === "void"
				? bet.stake
				: bet.stake * bet.decimalOdds;
	return (
		<li className="sb-bet">
			{bet.legs?.length ? (
				<div className="sb-bet-what">
					<b>
						{parlayName(
							bet.legs.map((leg) => ({ gid: marketGid(leg.market) })),
						)}
					</b>
				</div>
			) : (
				<What label={bet.label} links={links} market={bet.market} />
			)}
			<span className="sb-bet-odds">{formatAmerican(bet.americanOdds)}</span>
			<span className="sb-bet-money">
				<span>{formatSportsbookMoney(bet.stake)}</span>
				<span className="sb-bet-pays">{formatSportsbookMoney(pays)}</span>
			</span>
			<b
				className={clsx("sb-bet-result", {
					"text-success": result === "won",
					"text-danger": result === "lost",
					"sb-bet-open": result === undefined,
				})}
			>
				{result === undefined ? "Open" : RESULTS[result]}
			</b>
			<Legs bet={bet} links={links} />
		</li>
	);
};

export const BetList = ({ bets, links }: { bets: Bet[]; links: GameLinks }) => (
	<ul className="sb-bets">
		<li className="sb-bet sb-bets-head" aria-hidden>
			<span>Bet</span>
			<span>Odds</span>
			<span>Stake</span>
			<span>Pays</span>
			<span />
		</li>
		{bets.map((bet) => (
			<BetRow
				key={`${bet.betID}-${bet.result ?? "open"}`}
				bet={bet}
				links={links}
			/>
		))}
	</ul>
);

// --- What each has to bet with ------------------------------------------------------

// How the settled ones have gone.
const recordOf = (settled: Bet[]) => {
	let won = 0;
	let lost = 0;
	let net = 0;
	for (const bet of settled) {
		if (bet.result === "won") {
			won += 1;
			net += bet.stake * (bet.decimalOdds - 1);
		} else if (bet.result === "lost") {
			lost += 1;
			net -= bet.stake;
		}
	}
	return { won, lost, net };
};

const Money = ({ children, label }: { children: string; label: string }) => (
	<span className="sb-bank-stat">
		<b>{children}</b> {label}
	</span>
);

export const Bankroll = ({
	balances,
	wallet,
}: Pick<BookView, "balances" | "wallet">) => {
	const barStyle = useBarStyle();
	const { teamOf } = useBookTeams();
	const others = balances.filter(
		({ tid }) => !wallet.canBet || tid !== wallet.tid,
	);
	const mine = wallet.canBet ? teamOf(wallet.tid) : undefined;
	const { won, lost, net } = recordOf(wallet.history);
	const atRisk = wallet.bets.reduce((sum, bet) => sum + bet.stake, 0);
	if (!wallet.canBet && others.length === 0) {
		return null;
	}
	return (
		<div className="sb-bank">
			{wallet.canBet ? (
				<div className="sb-bar sb-bank-mine" style={barStyle(wallet.tid)}>
					<TeamLogo size={38} tid={wallet.tid} />
					<span className="sb-bar-words">
						<span className="sb-bar-sub">
							{mine ? `${mine.region} ${mine.name}` : null}
						</span>
						<span className="sb-bank-balance">
							{formatSportsbookMoneyFull(wallet.balance)}
						</span>
					</span>
					<span className="sb-bank-stats">
						{wallet.bets.length > 0 ? (
							<Money label="in play">{formatSportsbookMoney(atRisk)}</Money>
						) : null}
						{won + lost > 0 ? (
							<>
								<Money label="settled">{`${won}-${lost}`}</Money>
								<Money label="net">
									{`${net > 0 ? "+" : ""}${formatSportsbookMoney(net)}`}
								</Money>
							</>
						) : null}
					</span>
				</div>
			) : null}
			{others.map(({ balance, tid }) => (
				<div
					key={tid}
					className="sb-bar sb-bank-other"
					style={barStyle(tid)}
					title={teamOf(tid)?.name}
				>
					<TeamLogo size={22} tid={tid} />
					<span className="sb-bar-words">
						<span className="sb-bar-sub">{teamOf(tid)?.abbrev}</span>
						<b>{formatSportsbookMoneyFull(balance)}</b>
					</span>
				</div>
			))}
		</div>
	);
};

export const LeagueBets = ({
	leagueBets,
	links,
}: {
	leagueBets: BookView["leagueBets"];
	links: GameLinks;
}) => {
	const barStyle = useBarStyle();
	const { teamOf } = useBookTeams();
	return leagueBets.map(({ balance, open, settled, tid }) => {
		const t = teamOf(tid);
		const bets = [...open, ...settled];
		return (
			<section key={tid} className="sb-league-bets">
				<div className="sb-bar" style={barStyle(tid)}>
					<TeamLogo size={26} tid={tid} />
					<span className="sb-bar-words">
						<span className="sb-bar-name">
							{t ? `${t.region} ${t.name}` : null}
						</span>
					</span>
					<b className="sb-bar-end">{formatSportsbookMoneyFull(balance)}</b>
				</div>
				{bets.length > 0 ? (
					<BetList bets={bets} links={links} />
				) : (
					<div className="sb-none">No bets yet</div>
				)}
			</section>
		);
	});
};
