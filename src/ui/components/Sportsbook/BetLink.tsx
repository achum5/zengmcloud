import clsx from "clsx";
import type { ReactNode, SyntheticEvent } from "react";
import { helpers } from "../../util/helpers.ts";
import { realtimeUpdate } from "../../util/realtimeUpdate.ts";

// A GAME'S WAY INTO THE BOOK: a coin by it anywhere it's shown before it's
// over, straight to its own page of prices.

const TITLE = "Bet on this game";

export const bookGameUrl = (gid: number) =>
	helpers.leagueUrl(["sportsbook", "game", gid]);

const Coin = () => (
	<svg className="bet-coin" viewBox="0 0 14 14" aria-hidden="true">
		<circle cx="7" cy="7" r="7" fill="currentColor" />
		<path
			d="M9.3 5C9 4 8.200 3.600 7 3.600c-1.300 0-2.200.6-2.200 1.600 0 2.300 4.500 1.200 4.500 3.500 0 1.100-1 1.700-2.300 1.700S4.900 9.900 4.600 8.900M7 2.300v9.400"
			fill="none"
			strokeLinecap="round"
			strokeWidth="1.2"
		/>
	</svg>
);

// (With its line beside it, where that's shown: the line's the way in too.)
export const BetLink = ({
	children,
	className,
	gid,
}: {
	children?: ReactNode;
	className?: string;
	gid: number;
}) =>
	__SPORT === "basketball" ? (
		<a
			className={clsx("bet-link", className)}
			href={bookGameUrl(gid)}
			title={TITLE}
		>
			<Coin />
			{children}
		</a>
	) : (
		<span className={className}>{children}</span>
	);

// The same inside a scoreboard cell, which is a button already.
export const BetCoin = ({ gid }: { gid: number }) => {
	if (__SPORT !== "basketball") {
		return null;
	}
	const go = (event: SyntheticEvent) => {
		event.preventDefault();
		event.stopPropagation();
		void realtimeUpdate([], bookGameUrl(gid));
	};
	return (
		<span
			className="live-score-bet"
			role="link"
			tabIndex={0}
			title={TITLE}
			onClick={go}
			onKeyDown={(event) => {
				if (event.key === "Enter") {
					go(event);
				}
			}}
		>
			<Coin />
		</span>
	);
};
