// LOAD THE PAGE AGAIN AS A NEW LOAD, NOT AS A RELOAD.
//
// On iOS a reload hands the new page the old one's view state: WebKit saves
// the zoom, the scroll position, the exposed rect and the obscured insets to
// the history item when a Reload starts, and puts them back when it completes
// (HistoryController::updateForReloadOrReplace, then
// FrameLoader::checkLoadCompleteForThisFrame -> WebPage::restorePageState). A
// plain navigation restores none of it, and neither does opening the app.
//
// This app draws itself after the load completes, so all of that lands on a
// near-empty page, and an installed app came back from "Update and refresh"
// with the bar at the foot of the live game floating mid-screen and the court
// half under the header - until it was swiped closed and opened again. A new
// load of the same address is what opening it again does.
export const freshReload = () => {
	const { pathname, search } = window.location;
	// (Without the #: the same address with one is only a jump within the
	// page, not a load.)
	window.location.replace(`${pathname}${search}`);
};
