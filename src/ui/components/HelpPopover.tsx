import clsx from "clsx";
import type { ReactNode } from "react";
import { ClickPopover } from "./ClickPopover.tsx";

export const HelpPopover = ({
	children,
	className,
	maxWidth,
	style,
	title,
}: {
	children: ReactNode;
	className?: string;
	// For long help with pictures. It goes below the icon, where a phone has room for it and all of it can be scrolled to.
	maxWidth?: number;
	style?: {
		[key: string]: number | string;
	};
	title?: string;
}) => {
	return (
		<ClickPopover
			header={title}
			maxWidth={
				maxWidth === undefined
					? undefined
					: `min(${maxWidth}px, calc(100vw - 1rem))`
			}
			placement={maxWidth === undefined ? undefined : "bottom"}
			renderTarget={({ onClick }) => (
				<button
					type="button"
					className={clsx(
						className,
						"icon-button glyphicon glyphicon-question-sign help-icon",
					)}
					style={style}
					aria-label={title ? `Help: ${title}` : "Help"}
					onClick={onClick}
				/>
			)}
		>
			{children}
		</ClickPopover>
	);
};
