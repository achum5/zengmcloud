import clsx from "clsx";
import {
	americanToDecimal,
	formatAmerican,
	formatSportsbookMoney,
	formatSportsbookMoneyFull,
} from "../../../common/sportsbook.ts";
import type { BetSlip } from "./betSlip.ts";
import type { SlipPick } from "./followed.ts";
import { offerText } from "./offers.ts";
import { useLocal } from "../../util/local.ts";

// The slip as it's drawn: beside the page on a computer, a bar at the foot of
// a phone's screen that pulls up into it.

const Stake = ({
	odds,
	onChange,
	value,
}: {
	// What it pays, decimal.
	odds: number | undefined;
	onChange: (value: string) => void;
	value: string;
}) => {
	const stake = Number.parseFloat(value) || 0;
	return (
		<label className="sb-stake">
			<span>$</span>
			<input
				type="number"
				inputMode="decimal"
				min={0}
				placeholder="Stake"
				value={value}
				onChange={(event) => onChange(event.target.value)}
			/>
			<span className="sb-stake-pays">
				{stake > 0 && odds !== undefined
					? `Pays ${formatSportsbookMoney(stake * odds)}`
					: null}
			</span>
		</label>
	);
};

const PickRow = ({
	pick,
	sameGame,
	slip,
}: {
	pick: SlipPick;
	// One of a game's, priced together over them.
	sameGame?: boolean;
	slip: BetSlip;
}) => {
	const { closed, offer, was } = pick;
	return (
		<li
			className={clsx(
				"sb-pick",
				sameGame && "sb-pick-same",
				closed && "sb-pick-closed",
			)}
		>
			<div className="sb-pick-row">
				<button
					type="button"
					className="sb-pick-x"
					title="Remove"
					onClick={() => slip.remove(offer.key)}
				>
					<svg viewBox="0 0 10 10" aria-hidden>
						<path
							d="M1 1l8 8M9 1l-8 8"
							stroke="currentColor"
							strokeWidth="1.6"
						/>
					</svg>
				</button>
				<div className="sb-pick-what">
					<b>{offer.title}</b>
					{sameGame ? null : <span>{offer.sub}</span>}
					{closed ? (
						<span className="text-danger">Off the board</span>
					) : was ? (
						<span className="sb-pick-was">Was {offerText(was)}</span>
					) : null}
				</div>
				{sameGame ? null : (
					<span className="sb-pick-odds">{formatAmerican(offer.odds)}</span>
				)}
			</div>
			{closed || slip.parlay ? null : (
				<Stake
					odds={americanToDecimal(offer.odds)}
					value={pick.stake}
					onChange={(stake) => slip.setStake(offer.key, stake)}
				/>
			)}
		</li>
	);
};

// A parlay's picks, a game's together: what they pay is theirs, not each one's.
const ParlayPicks = ({ slip }: { slip: BetSlip }) =>
	slip.groups.map(({ odds, picks }) => {
		const { offer } = picks[0]!;
		if (picks.length === 1) {
			return <PickRow key={offer.key} pick={picks[0]!} slip={slip} />;
		}
		return (
			<li key={offer.key} className="sb-same-game">
				<div className="sb-same-game-head" title="Same game parlay">
					<span>{offer.sub}</span>
					{odds === undefined || slip.conflict || slip.numClosed > 0 ? null : (
						<b>{formatAmerican(odds)}</b>
					)}
				</div>
				<ul>
					{picks.map((pick) => (
						<PickRow key={pick.offer.key} pick={pick} sameGame slip={slip} />
					))}
				</ul>
			</li>
		);
	});

const Slip = ({ balance, slip }: { balance: number; slip: BetSlip }) => {
	const { mpOnlyWatches } = useLocal(["mpOnlyWatches"]);
	const { conflict, numClosed, parlay, picks, receipt, risk } = slip;
	if (receipt && picks.length === 0) {
		return (
			<>
				<ul className="sb-picks">
					{receipt.map((r, i) => (
						<li key={i} className="sb-pick">
							<div className="sb-pick-what">
								<b>{r.title}</b>
								<span>{r.sub}</span>
								<span>
									{formatSportsbookMoney(r.stake)} to win{" "}
									{formatSportsbookMoney(r.toWin)}
								</span>
							</div>
						</li>
					))}
				</ul>
				<div className="sb-slip-foot">
					<button
						type="button"
						className="btn btn-secondary w-100"
						onClick={slip.clear}
					>
						Done
					</button>
				</div>
			</>
		);
	}
	if (picks.length === 0) {
		return <div className="sb-slip-none">No picks</div>;
	}
	const tooMuch = risk > balance;
	const blocked = parlay && (conflict !== undefined || numClosed > 0);
	const unpriced = parlay && !blocked && slip.parlayOdds === undefined;
	return (
		<>
			{slip.canParlay ? (
				<div className="sb-slip-kinds" role="tablist">
					{([false, true] as const).map((on) => (
						<button
							key={on ? "parlay" : "straight"}
							type="button"
							role="tab"
							aria-selected={parlay === on}
							className={parlay === on ? "active" : undefined}
							onClick={() => slip.setParlay(on)}
						>
							{!on
								? "Straight"
								: conflict || numClosed > 0 || slip.parlayOdds === undefined
									? "Parlay"
									: `Parlay ${formatAmerican(slip.parlayOdds)}`}
						</button>
					))}
				</div>
			) : null}
			<ul className="sb-picks">
				{parlay ? (
					<ParlayPicks slip={slip} />
				) : (
					picks.map((pick) => (
						<PickRow key={pick.offer.key} pick={pick} slip={slip} />
					))
				)}
			</ul>
			<div className="sb-slip-foot">
				{parlay && conflict ? (
					<div className="text-danger small">{conflict}</div>
				) : unpriced && slip.noPrice ? (
					<div className="text-danger small">
						No price on these together right now.
					</div>
				) : parlay ? (
					<Stake
						odds={slip.parlayDecimal}
						value={slip.parlayStake}
						onChange={slip.setParlayStake}
					/>
				) : null}
				{slip.problem ? (
					<div className="text-danger small" role="alert">
						{slip.problem}
					</div>
				) : null}
				<button
					type="button"
					className="btn btn-success w-100"
					disabled={
						slip.placing ||
						risk <= 0 ||
						tooMuch ||
						blocked ||
						unpriced ||
						mpOnlyWatches
					}
					title={mpOnlyWatches ? "Only GMs can bet" : undefined}
					onClick={slip.place}
				>
					{tooMuch
						? `Only ${formatSportsbookMoneyFull(Math.floor(balance))} left`
						: slip.placing
							? "Placing..."
							: risk > 0 && !unpriced && !blocked
								? `Bet ${formatSportsbookMoney(risk)} to win ${formatSportsbookMoney(slip.pays - risk)}`
								: unpriced && !slip.noPrice
									? "Pricing..."
									: "Enter a stake"}
				</button>
			</div>
		</>
	);
};

const Head = ({ slip }: { slip: BetSlip }) => {
	const n = slip.picks.length;
	const placed = n === 0 ? (slip.receipt?.length ?? 0) : 0;
	return (
		<>
			<b>
				{placed > 0
					? placed === 1
						? "Bet placed"
						: `${placed} bets placed`
					: "Bet Slip"}
			</b>
			{n > 0 ? <span className="sb-slip-n">{n}</span> : null}
		</>
	);
};

export const BetSlipCard = ({
	balance,
	slip,
}: {
	balance: number;
	slip: BetSlip;
}) => (
	<div className="sb-slip">
		<div className="sb-slip-head">
			<Head slip={slip} />
			{slip.picks.length > 0 ? (
				<button type="button" onClick={slip.clear}>
					Clear
				</button>
			) : null}
		</div>
		<Slip balance={balance} slip={slip} />
	</div>
);

export const PhoneBetSlip = ({
	balance,
	slip,
}: {
	balance: number;
	slip: BetSlip;
}) =>
	slip.picks.length === 0 && !slip.receipt ? null : (
		<div className="sb-slip sb-slip-phone">
			<div className="sb-slip-head">
				<button
					type="button"
					className="sb-slip-pull"
					aria-expanded={slip.open}
					onClick={() => slip.setOpen(!slip.open)}
				>
					<Head slip={slip} />
					<span className="ms-auto">
						{slip.open
							? null
							: slip.risk > 0 && slip.pays > slip.risk
								? `${formatSportsbookMoney(slip.risk)} to win ${formatSportsbookMoney(slip.pays - slip.risk)}`
								: slip.picks.length === 1
									? offerText(slip.picks[0]!.offer)
									: null}
					</span>
					<svg
						className={clsx("sb-slip-chevron", slip.open && "open")}
						viewBox="0 0 12 8"
						aria-hidden
					>
						<path
							d="M1 6.5l5-5 5 5"
							fill="none"
							stroke="currentColor"
							strokeWidth="1.8"
						/>
					</svg>
				</button>
				{slip.open && slip.picks.length > 0 ? (
					<button type="button" onClick={slip.clear}>
						Clear
					</button>
				) : null}
			</div>
			{slip.open ? <Slip balance={balance} slip={slip} /> : null}
		</div>
	);
