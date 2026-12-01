interface StatusBadgeProps {
  label: string;
  tone?: "neutral" | "gold" | "purple";
}

export function StatusBadge({ label, tone = "neutral" }: StatusBadgeProps) {
  const toneClass = tone === "neutral" ? "" : `tone-${tone}`;

  return (
    <span className={`status-badge ${toneClass}`}>
      <span className="status-badge-dot" aria-hidden="true" />
      {label}
    </span>
  );
}
