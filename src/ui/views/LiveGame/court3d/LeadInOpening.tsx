import { useMemo, type RefObject } from "react";
import { type BarState, LeadInBar } from "./LeadInBar.tsx";
import type { LeadInInfo } from "./LeadIn.tsx";
import type { OpenParts } from "./broadcastOpen.ts";
import { leadInBarOutMs } from "./leadInBarMoves.ts";
import type { FrontTurn } from "./leadInFront.ts";

// A BROADCAST'S OWN OPENING, PUT UP in place of ours (LeadInDoors.tsx): its
// title, then its picture of the two teams, up till there is an arena to
// open on (see leadInFront.ts for when). Pictures and words moved on the
// compositor, nothing drawn a frame at a time and no graphics card asked
// for: it goes on as smoothly while the device builds the game.

// (Under a picture of the teams that covers it, it stays till that is all in;
// under one that lets the city through, it goes as it says, or is cut from.)
const titleState = (turn: FrontTurn, parts: OpenParts): BarState =>
	turn === "title"
		? "in"
		: turn === "shut" &&
			  parts.title &&
			  (!parts.over || leadInBarOutMs(parts.title) > 0)
			? "out"
			: "hidden";
// (Its lettering makes way for a story card, what it stands on staying up: a
// title held, or what goes over the city. A whole picture of the two teams
// stays, dimmed under it.)
const holdState = (turn: FrontTurn, parts: OpenParts): BarState =>
	turn === "card" && (!parts.title || parts.over !== undefined)
		? "out"
		: turn === "shut" || turn === "hold" || turn === "card"
			? "in"
			: turn === "open"
				? "out"
				: "hidden";

// What is behind it with no city: its own picture or color.
const underOf = ({ image, hold, bar }: OpenParts) => {
	const src = image ?? hold.image;
	return src
		? `center / cover no-repeat url("${src.replaceAll('"', "%22")}") #0a0c12`
		: bar || typeof hold.background !== "string"
			? "radial-gradient(75% 60% at 50% 78%, #4a4350, #161a26 60%, #0a0c12)"
			: hold.background;
};

export const LeadInOpening = ({
	parts,
	info,
	turn,
	openMs,
	stillRef,
	still,
}: {
	parts: OpenParts;
	info: LeadInInfo;
	turn: FrontTurn;
	// How long the arena takes to come in under it.
	openMs: number;
	// The last of the city, held under it (see LeadInOpen's `over`) - and
	// whether there is any.
	stillRef: RefObject<HTMLCanvasElement | null>;
	still: boolean;
}) => {
	const of = {
		teams: info.teams,
		...(info.barTitle ? { title: info.barTitle } : {}),
		...(info.site ? { site: info.site } : {}),
		full: true,
	};
	// (Over the city: nothing of its own behind it.)
	const clear = still && parts.over !== undefined;
	const held = useMemo(() => {
		const { background: _b, image: _i, ...bare } = parts.hold;
		return clear && !parts.bar ? bare : parts.hold;
	}, [parts, clear]);
	const title = titleState(turn, parts);
	const hold = holdState(turn, parts);
	const going = turn === "open";
	return (
		<>
			{parts.over ? (
				<canvas
					ref={stillRef}
					width={1}
					height={1}
					style={{
						position: "absolute",
						inset: 0,
						width: "100%",
						height: "100%",
						visibility: still && hold !== "hidden" ? "visible" : "hidden",
						opacity: going ? 0 : 1,
						transition: `opacity ${openMs}ms ease-in`,
					}}
				/>
			) : null}
			{(parts.bar || (hold === "out" && !going)) &&
			!clear &&
			hold !== "hidden" ? (
				<div
					style={{
						position: "absolute",
						inset: 0,
						background: underOf(parts),
						opacity: going ? 0 : 1,
						transition: `opacity ${openMs}ms ease-in`,
					}}
				/>
			) : null}
			{/* (There from the first, out of sight: its pictures in, its words
			    fitted. Gone once it is over.) */}
			{parts.title &&
			(turn === "black" || turn === "city" || title !== "hidden") ? (
				<LeadInBar style={parts.title} state={title} {...of} />
			) : null}
			{turn === "gone" ? null : (
				<LeadInBar style={held} state={hold} {...of} full={!parts.bar} />
			)}
		</>
	);
};
