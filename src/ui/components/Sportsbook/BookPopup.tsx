import { useEffect } from "react";
import { isCollegeGid } from "../../../common/college.ts";
import { formatSportsbookMoneyFull } from "../../../common/sportsbook.ts";
import type { View } from "../../../common/types.ts";
import { useViewHere } from "../../hooks/useViewHere.ts";
import { useViewData } from "../../util/viewManager.tsx";
import { ErrorBoundary } from "../ErrorBoundary.tsx";
import { Modal } from "../Modal.tsx";
import { closeBook, useBookPopup } from "./bookPopupStore.ts";
import { bookUrl } from "./bookTeams.tsx";
import { BookLoading, GameBook, useGameNow } from "./GameBook.tsx";

// A GAME'S PAGE IN THE BOOK, OVER THE PAGE ITS COIN IS ON (BetLink.tsx): the
// same board and the same slip, so it's bet on without leaving.

const Loaded = (props: View<"sportsbookGame">) => (
	<GameBook {...props} now={useGameNow(props)} overPage />
);

const Popup = ({ gid }: { gid: number }) => {
	const props = useViewHere("sportsbookGame", { gid: String(gid) });
	return (
		<Modal
			show
			scrollable
			fullscreen="lg-down"
			dialogClassName="sb-modal"
			aria-label="Sportsbook"
			onHide={closeBook}
		>
			<Modal.Header closeButton>
				<Modal.Title>Sportsbook</Modal.Title>
				<a href={bookUrl(isCollegeGid(gid))}>All games</a>
				{props?.wallet.canBet ? (
					<b title="Your balance">
						{formatSportsbookMoneyFull(props.wallet.balance)}
					</b>
				) : null}
			</Modal.Header>
			<Modal.Body>
				<ErrorBoundary>
					{props ? <Loaded {...props} /> : <BookLoading />}
				</ErrorBoundary>
			</Modal.Body>
		</Modal>
	);
};

export const BookPopup = () => {
	const gid = useBookPopup((state) => state.gid);
	// (Gone to another page, by a link on it or back: it goes.)
	const navigationId = useViewData((state) => state.navigationId);
	useEffect(() => closeBook, [navigationId]);
	return gid === undefined ? null : <Popup key={gid} gid={gid} />;
};
