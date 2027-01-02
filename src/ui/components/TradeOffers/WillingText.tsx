import clsx from "clsx";

export const WillingText = ({
	className,
	willing,
}: {
	className?: string;
	willing: boolean | undefined;
}) => {
	if (willing === false) {
		return (
			<div className={clsx("text-danger fw-bold", className)}>
				AI team is no longer willing to make this trade!
			</div>
		);
	}

	return null;
};
