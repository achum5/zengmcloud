import { useEffect, useRef, useState } from "react";
import type { CardSubject } from "../../common/cardTemplate.ts";
import { toWorker } from "../util/toWorker.ts";
import { useLocal } from "../util/local.ts";
import { usePlayerFace } from "../util/playerFaces.ts";
import { useCardTemplate } from "../util/cardTemplates.ts";
import { TradingCardFace } from "./TradingCard.tsx";

// A player's cards, newest first: one for each season he played, and that
// season's other cards (awards, a team he led, milestones, big games, a big
// season, the playoffs, his farewell, his draft, a team he left). Tap one to
// see it big; tap it again to turn it over.

export type CardNoLook = Omit<CardSubject, "look">;

export const cardKey = (card: CardNoLook) =>
	`${card.pid}-${card.season}-${card.team.abbrev}-${card.special ?? ""}`;

const useCardSubject = (card: CardNoLook): CardSubject => {
	const { lid } = useLocal(["lid"]);
	const face = usePlayerFace(card.pid, card.season, lid);
	return {
		...card,
		look: {
			face: face?.face,
			imgURL: face?.imgURL,
			jersey: card.wear ? card.wear.jersey : face?.jersey,
			colors: card.wear?.colors ?? face?.colors,
			tid: card.wear ? card.wear.tid : face?.tid,
			season: card.wear ? card.season : face?.season,
		},
	};
};

// "Gold 7/10", "Most Valuable Player", or nothing on a base card.
export const cardVersion = (card: CardNoLook) =>
	card.tier && card.tier.id !== "base"
		? card.tier.of !== undefined
			? `${card.tier.label} ${card.tier.serial}/${card.tier.of}`
			: card.tier.label
		: undefined;

export const cardCaption = (card: CardNoLook) =>
	[String(card.season), cardVersion(card), card.rookie ? "RC" : undefined]
		.filter(Boolean)
		.join(" · ");

// The big card leans toward the pointer, or a finger dragged across it, and
// sways a little when left alone. Its foil and gloss follow the lean (see
// TradingCardFace's `live`), through properties set here every frame.
const useCardTilt = () => {
	const ref = useRef<HTMLDivElement>(null);
	// A drag across the card is not a tap to turn it over.
	const dragged = useRef(false);
	useEffect(() => {
		const el = ref.current;
		if (!el) {
			return;
		}
		const still = window.matchMedia("(prefers-reduced-motion: reduce)").matches;
		let held: { x: number; y: number } | undefined;
		let down: { x: number; y: number } | undefined;
		let x = 0;
		let y = 0;
		let last = performance.now();
		const start = last;
		let frame = requestAnimationFrame(function step(now) {
			const t = (now - start) / 1000;
			const toX = held ? held.x : still ? 0 : Math.sin(t * 0.9) * 0.55;
			const toY = held ? held.y : still ? 0 : Math.sin(t * 0.6 + 1) * 0.3;
			const k = 1 - Math.exp(-(now - last) / 110);
			last = now;
			x += (toX - x) * k;
			y += (toY - y) * k;
			const lean = Math.max(-1, Math.min(1, x * 1.3));
			el.style.setProperty("--card-tilt-x", x.toFixed(3));
			el.style.setProperty("--card-tilt-y", y.toFixed(3));
			el.style.setProperty("--card-foil-l", Math.max(0, -lean).toFixed(3));
			el.style.setProperty("--card-foil-c", (1 - Math.abs(lean)).toFixed(3));
			el.style.setProperty("--card-foil-r", Math.max(0, lean).toFixed(3));
			frame = requestAnimationFrame(step);
		});
		const onMove = (event: PointerEvent) => {
			const box = el.getBoundingClientRect();
			held = {
				x: Math.max(
					-1,
					Math.min(1, ((event.clientX - box.left) / box.width) * 2 - 1),
				),
				y: Math.max(
					-1,
					Math.min(1, ((event.clientY - box.top) / box.height) * 2 - 1),
				),
			};
			if (
				down &&
				Math.hypot(event.clientX - down.x, event.clientY - down.y) > 10
			) {
				dragged.current = true;
			}
		};
		const onDown = (event: PointerEvent) => {
			down = { x: event.clientX, y: event.clientY };
			dragged.current = false;
		};
		const onUp = (event: PointerEvent) => {
			down = undefined;
			if (event.pointerType !== "mouse") {
				held = undefined;
			}
		};
		const onLeave = () => {
			held = undefined;
		};
		el.addEventListener("pointermove", onMove);
		el.addEventListener("pointerdown", onDown);
		el.addEventListener("pointerup", onUp);
		el.addEventListener("pointercancel", onLeave);
		el.addEventListener("pointerleave", onLeave);
		return () => {
			cancelAnimationFrame(frame);
			el.removeEventListener("pointermove", onMove);
			el.removeEventListener("pointerdown", onDown);
			el.removeEventListener("pointerup", onUp);
			el.removeEventListener("pointercancel", onLeave);
			el.removeEventListener("pointerleave", onLeave);
		};
	}, []);
	return { ref, dragged };
};

export const CardViewer = ({
	card,
	caption,
	onClose,
}: {
	card: CardNoLook;
	caption: string;
	onClose: () => void;
}) => {
	const subject = useCardSubject(card);
	const [flipped, setFlipped] = useState(false);
	const template = useCardTemplate(card.season, card.pid);
	const tilt = useCardTilt();

	useEffect(() => {
		const onKeyDown = (event: KeyboardEvent) => {
			if (event.key === "Escape") {
				onClose();
			}
			if (event.key === " " || event.key === "Enter") {
				event.preventDefault();
				setFlipped((prev) => !prev);
			}
		};
		document.addEventListener("keydown", onKeyDown);
		return () => {
			document.removeEventListener("keydown", onKeyDown);
		};
	}, [onClose]);

	const width = Math.round(
		Math.min(
			window.innerWidth * 0.88,
			(window.innerHeight * 0.8 * template.width) / template.height,
			500,
		),
	);

	return (
		// eslint-disable-next-line jsx-a11y/click-events-have-key-events, jsx-a11y/no-static-element-interactions -- Esc, space and enter are listened for on the document
		<div className="trading-card-viewer" onClick={onClose}>
			<div className="d-flex flex-column align-items-center">
				{/* eslint-disable-next-line jsx-a11y/click-events-have-key-events, jsx-a11y/no-static-element-interactions -- As above */}
				<div
					ref={tilt.ref}
					className="trading-card-flipper"
					style={{ width, height: (width * template.height) / template.width }}
					onClick={(event) => {
						event.stopPropagation();
						if (!tilt.dragged.current) {
							setFlipped((prev) => !prev);
						}
					}}
				>
					<div className="trading-card-tilt">
						<div
							className={`trading-card-flipper-inner${flipped ? " flipped" : ""}`}
						>
							<div className="trading-card-side">
								<TradingCardFace
									template={template}
									subject={subject}
									width={width}
									live
								/>
							</div>
							<div className="trading-card-side trading-card-side-back">
								<TradingCardFace
									template={template}
									subject={subject}
									side="back"
									width={width}
									live
								/>
							</div>
						</div>
					</div>
				</div>
				<div className="text-white-50 mt-2 small">{caption}</div>
			</div>
		</div>
	);
};

export const CardTile = ({
	card,
	caption,
	width,
	onOpen,
}: {
	card: CardNoLook;
	caption: string;
	width: number;
	onOpen: () => void;
}) => {
	const subject = useCardSubject(card);
	const template = useCardTemplate(card.season, card.pid);
	return (
		<button
			type="button"
			className="trading-card-tile"
			style={{ width }}
			onClick={onOpen}
			title={caption}
		>
			<TradingCardFace template={template} subject={subject} width={width} />
			<span className="trading-card-caption">{caption}</span>
		</button>
	);
};

export const PlayerTradingCards = ({ pid }: { pid: number }) => {
	const [cards, setCards] = useState<CardNoLook[] | undefined>();
	const [open, setOpen] = useState<CardNoLook | undefined>();

	useEffect(() => {
		let live = true;
		setCards(undefined);
		void (async () => {
			const result = await toWorker("main", "getPlayerTradingCards", pid);
			if (live) {
				setCards(result);
			}
		})();
		return () => {
			live = false;
		};
	}, [pid]);

	if (!cards) {
		return <div className="trading-card-row" style={{ minHeight: 190 }} />;
	}
	if (cards.length === 0) {
		return <p>None</p>;
	}

	const width = window.innerWidth < 576 ? 118 : 140;

	return (
		<>
			<div className="trading-card-row">
				{cards.map((card) => (
					<CardTile
						key={cardKey(card)}
						card={card}
						caption={cardCaption(card)}
						width={width}
						onOpen={() => {
							setOpen(card);
						}}
					/>
				))}
			</div>
			{open ? (
				<CardViewer
					card={open}
					caption={cardCaption(open)}
					onClose={() => {
						setOpen(undefined);
					}}
				/>
			) : null}
		</>
	);
};
