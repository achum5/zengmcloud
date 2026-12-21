import clsx from "clsx";
import { formatGameDate } from "../../common/calendarDates.ts";
import { formatTip } from "../../common/tipTimes.ts";

// The night a game is (or was) played, on a calendar schedule, and when it
// tips. (A college tournament game: its tournament, region and round after
// it.)
export const GameDate = ({
	className,
	date,
	tip,
	tourney,
}: {
	className?: string;
	date: string | undefined;
	tip?: number;
	tourney?: string;
}) =>
	date === undefined && tip === undefined && tourney === undefined ? null : (
		<div className={clsx("text-body-secondary small mb-1", className)}>
			{[
				date !== undefined ? formatGameDate(date, "full") : undefined,
				tip !== undefined ? `${formatTip(tip)} ET` : undefined,
				tourney,
			]
				.filter((x) => x !== undefined)
				.join(" · ")}
		</div>
	);
