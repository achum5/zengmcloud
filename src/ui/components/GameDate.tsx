import clsx from "clsx";
import { formatGameDate } from "../../common/calendarDates.ts";

// The night a game is (or was) played, on a calendar schedule. Nothing on
// classic numbered days. (A college tournament game: its tournament, region
// and round after it.)
export const GameDate = ({
	className,
	date,
	tourney,
}: {
	className?: string;
	date: string | undefined;
	tourney?: string;
}) =>
	date === undefined && tourney === undefined ? null : (
		<div className={clsx("text-body-secondary small mb-1", className)}>
			{[date !== undefined ? formatGameDate(date, "full") : undefined, tourney]
				.filter((x) => x !== undefined)
				.join(" · ")}
		</div>
	);
