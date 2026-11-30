import { useEffect, useState } from "react";
import type { CardSubject } from "../../common/cardTemplate.ts";
import { toWorker } from "../util/toWorker.ts";
import { useLocal } from "../util/local.ts";
import { usePlayerFace } from "../util/playerFaces.ts";
import { useCardTemplate } from "../util/cardTemplates.ts";
import { TradingCardFace } from "./TradingCard.tsx";

// A player's cards, one for each season he played and one for each award or
// honor, newest first. Tap one to see it big; tap it again to turn it over.

export type CardNoLook = Omit<CardSubject, "look">;

export const cardKey = (card: CardNoLook) =>
	`${card.pid}-${card.season}-${card.special ?? ""}`;

const useCardSubject = (card: CardNoLook): CardSubject => {
	const { lid } = useLocal(["lid"]);
	const face = usePlayerFace(card.pid, card.season, lid);
	return {
		...card,
		look: {
			face: face?.face,
			imgURL: face?.imgURL,
			jersey: face?.jersey,
			colors: face?.colors,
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
					className="trading-card-flipper"
					style={{ width, height: (width * template.height) / template.width }}
					onClick={(event) => {
						event.stopPropagation();
						setFlipped((prev) => !prev);
					}}
				>
					<div
						className={`trading-card-flipper-inner${flipped ? " flipped" : ""}`}
					>
						<div className="trading-card-side">
							<TradingCardFace
								template={template}
								subject={subject}
								width={width}
							/>
						</div>
						<div className="trading-card-side trading-card-side-back">
							<TradingCardFace
								template={template}
								subject={subject}
								side="back"
								width={width}
							/>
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
