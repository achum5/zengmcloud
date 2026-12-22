import clsx from "clsx";
import { useRef } from "react";
import {
	americanToDecimal,
	formatAmerican,
} from "../../../common/sportsbook.ts";
import type { BetSlip } from "./betSlip.ts";
import type { Offer } from "./offers.ts";

const Lock = () => (
	<svg className="sb-lock" viewBox="0 0 12 14" aria-hidden>
		<path
			d="M3.2 6V4a2.8 2.8 0 0 1 5.6 0v2"
			fill="none"
			stroke="currentColor"
			strokeWidth="1.6"
		/>
		<rect x="1" y="6" width="10" height="7.5" rx="1.2" fill="currentColor" />
	</svg>
);

const numberOf = (offer: Offer) =>
	"line" in offer.market ? offer.market.line : 0;

// Which way it went: its number, or at the same number what it pays.
const wentUp = (from: Offer, to: Offer) =>
	numberOf(from) === numberOf(to)
		? americanToDecimal(to.odds) > americanToDecimal(from.odds)
		: numberOf(to) > numberOf(from);

// A PRICE, to tap onto the slip: its number, then what it pays. With no offer
// it's locked, in the same place. When it moves, a mark in its corner says
// which way for a few seconds.
export const PriceCell = ({
	offer,
	slip,
}: {
	offer: Offer | undefined;
	slip: BetSlip;
}) => {
	const last = useRef<{ move: number; offer: Offer; up: boolean }>(undefined);
	if (offer) {
		const before = last.current;
		if (before?.offer.key !== offer.key) {
			last.current = { move: 0, offer, up: false };
		} else if (
			before.offer.odds !== offer.odds ||
			before.offer.line !== offer.line
		) {
			last.current = {
				move: before.move + 1,
				offer,
				up: wentUp(before.offer, offer),
			};
		}
	}
	if (!offer) {
		return (
			<span className="sb-price sb-price-off" title="Off the board">
				<Lock />
			</span>
		);
	}
	const on = slip.has(offer.key);
	const { move, up } = last.current!;
	return (
		<button
			type="button"
			className={clsx("sb-price", on && "sb-price-on")}
			aria-label={`${offer.title} ${formatAmerican(offer.odds)}, ${offer.sub}`}
			aria-pressed={on}
			disabled={!slip.canBet}
			onClick={() => slip.toggle(offer)}
		>
			{offer.line === undefined ? null : (
				<span className="sb-price-line">{offer.line}</span>
			)}
			<span
				className={offer.line === undefined ? "sb-price-line" : "sb-price-odds"}
			>
				{formatAmerican(offer.odds)}
			</span>
			{move > 0 ? (
				<span
					key={move}
					className={up ? "sb-moved sb-moved-up" : "sb-moved sb-moved-down"}
					aria-hidden
				/>
			) : null}
		</button>
	);
};
