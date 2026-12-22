import clsx from "clsx";
import type { CSSProperties } from "react";
import { excitementOf } from "../../common/liveDirector.ts";
import { useLiveGame } from "../hooks/useLiveGames.ts";

// (Red all the way from the 60s up.)
const FULL_RED = 1.6;

// How exciting a game being played live is right now, 0 to 100, beside its
// score (see common/liveDirector.ts): the flame redder the more it is.
export const Excitement = ({
	className,
	gid,
}: {
	className?: string;
	gid: number;
}) => {
	const game = useLiveGame(gid);
	const excitement = game && excitementOf(game);
	if (excitement === undefined) {
		return null;
	}
	return (
		<span
			className={clsx("excitement", className)}
			style={
				{
					"--excitement": `${Math.min(100, FULL_RED * excitement)}%`,
				} as CSSProperties
			}
			title="Excitement, 0 to 100"
		>
			<svg viewBox="0 0 10 12" aria-hidden="true">
				<path
					d="M5.4 0c.3 2-.7 3-1.7 4.200C2.500 5.600 1 6.700 1 8.400 1 10.500 2.800 12 5 12s4-1.500 4-3.800C9 6.300 7.900 5.200 7.300 4.200 7.100 5 6.800 5.500 6.200 5.800 6.600 3.700 6.500 1.400 5.400 0z"
					fill="currentColor"
				/>
			</svg>
			<span>{excitement}</span>
		</span>
	);
};
