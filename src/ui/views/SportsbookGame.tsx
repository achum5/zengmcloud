import { formatSportsbookMoneyFull } from "../../common/sportsbook.ts";
import type { View } from "../../common/types.ts";
import { bookUrl } from "../components/Sportsbook/bookTeams.tsx";
import { GameBook, useGameNow } from "../components/Sportsbook/GameBook.tsx";
import useTitleBar from "../hooks/useTitleBar.tsx";

const SportsbookGame = (props: View<"sportsbookGame">) => {
	const { college, wallet } = props;
	const now = useGameNow(props);
	const { board } = now;
	useTitleBar({
		title: board
			? college
				? `${board.away.region} at ${board.home.region}`
				: `${board.away.name} at ${board.home.name}`
			: "Sportsbook",
	});
	return (
		<GameBook
			{...props}
			now={now}
			head={
				<div className="sb-crumbs">
					<a href={bookUrl(college)}>All games</a>
					{wallet.canBet ? (
						<b title="Your balance">
							{formatSportsbookMoneyFull(wallet.balance)}
						</b>
					) : null}
				</div>
			}
		/>
	);
};

export default SportsbookGame;
