import json
from pathlib import Path

import numpy as np
import pandas as pd


ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "artifacts" / "factorial"

CONFIG = json.loads(
    (ROOT / "config" / "factorial_analysis.json")
    .read_text(encoding="utf-8")
)

GROUPS = CONFIG["groups"]

ACTIVE = [
    variable
    for group in GROUPS.values()
    for variable in group
]


def weighted_covariance(X, Y, weights):
    return X.T @ (weights[:, None] * Y)


def decompose(X, weights):
    covariance = weighted_covariance(X, X, weights)

    values, vectors = np.linalg.eigh(covariance)

    order = np.argsort(values)[::-1]

    values = values[order]
    vectors = vectors[:, order]

    positive = values > 1e-10

    values = values[positive]
    vectors = vectors[:, positive]

    # Stabilize arbitrary axis signs.
    for j in range(vectors.shape[1]):
        anchor = np.argmax(
            np.abs(vectors[:, j])
        )

        if vectors[anchor, j] < 0:
            vectors[:, j] *= -1

    return values, vectors


def indicator_matrix(profiles, variables):
    blocks = []
    metadata = []

    for variable in variables:
        categories = sorted(
            profiles[variable].astype(str).unique()
        )

        assert len(categories) >= 2, variable

        for category in categories:
            blocks.append(
                (
                    profiles[variable].astype(str)
                    == category
                ).to_numpy(dtype=float)
            )

            metadata.append({
                "variable": variable,
                "category": category,
            })

    Z = np.column_stack(blocks)

    assert np.allclose(
        Z.sum(axis=1),
        len(variables),
    )

    return Z, pd.DataFrame(metadata)


def eigenvalue_table(values):
    return pd.DataFrame({
        "dimension": np.arange(
            1, len(values) + 1
        ),
        "eigenvalue": values,
        "inertia_pct": (
            values / values.sum() * 100
        ),
        "cumulative_pct": (
            np.cumsum(values)
            / values.sum() * 100
        ),
    })


def barycenters(Z, scores, weights):
    proportions = Z.T @ weights

    return (
        Z.T @ (weights[:, None] * scores)
        / proportions[:, None]
    )


def supplementary_profiles(
    profiles, scores, weights, dimensions
):
    rows = []

    for variable in CONFIG[
        "supplementary_variables"
    ]:
        for category in sorted(
            profiles[variable].unique()
        ):
            mask = (
                profiles[variable] == category
            ).to_numpy()

            row = {
                "variable": variable,
                "category": str(category),
                "trips": int(
                    profiles.loc[mask, "count"].sum()
                ),
            }

            center = np.average(
                scores[mask],
                axis=0,
                weights=weights[mask],
            )

            for j in range(dimensions):
                row[f"dim_{j + 1}"] = float(
                    center[j]
                )

            rows.append(row)

    return pd.DataFrame(rows)


def run_mca(profiles, Z, metadata, weights):
    q = len(ACTIVE)

    proportions = Z.T @ weights

    assert (proportions > 0).all()

    X = (
        (Z - proportions)
        / np.sqrt(q * proportions)
    )

    values, vectors = decompose(X, weights)

    dimensions = min(
        CONFIG["dimensions_to_report"],
        len(values),
    )

    scores = X @ vectors[:, :dimensions]

    coordinates = (
        vectors[:, :dimensions]
        * np.sqrt(values[:dimensions])
        / np.sqrt(proportions / q)[:, None]
    )

    contributions = (
        vectors[:, :dimensions] ** 2
        * 100
    )

    squared_distances = (
        1 / proportions - 1
    )

    cos2 = (
        coordinates ** 2
        / squared_distances[:, None]
    )

    expected_inertia = (
        Z.shape[1] - q
    ) / q

    assert np.isclose(
        values.sum(),
        expected_inertia,
    )

    assert np.allclose(
        contributions.sum(axis=0),
        100,
    )

    assert np.all(
        cos2.sum(axis=1) <= 1 + 1e-8
    )

    categories = metadata.copy()

    categories["trips"] = np.rint(
        proportions * profiles["count"].sum()
    ).astype(int)

    categories["share"] = proportions

    categories["rare"] = (
        proportions
        < CONFIG["rare_category_threshold"]
    )

    for j in range(dimensions):
        categories[f"dim_{j + 1}"] = (
            coordinates[:, j]
        )

        categories[f"contrib_{j + 1}_pct"] = (
            contributions[:, j]
        )

        categories[f"cos2_{j + 1}"] = cos2[:, j]

    eigen = eigenvalue_table(values)

    eigen["above_average_inertia"] = (
        eigen["eigenvalue"] > 1 / q
    )

    eigen.to_csv(
        OUT / "mca_eigenvalues.csv",
        index=False,
    )

    categories.to_csv(
        OUT / "mca_categories.csv",
        index=False,
    )

    contribution_columns = [
        f"contrib_{j + 1}_pct"
        for j in range(dimensions)
    ]

    variable_contributions = (
        categories.groupby("variable")
        [contribution_columns]
        .sum()
        .reset_index()
    )

    variable_contributions.to_csv(
        OUT / "mca_variable_contributions.csv",
        index=False,
    )

    supplementary_profiles(
        profiles, scores, weights, dimensions
    ).to_csv(
        OUT / "mca_supplementary_profiles.csv",
        index=False,
    )

    print("\n=== MCA EIGENVALUES ===")
    print(eigen.round(6).to_string(index=False))

    print("\n=== MCA VARIABLE CONTRIBUTIONS ===")
    print(
        variable_contributions.round(4)
        .to_string(index=False)
    )

    for j in range(min(3, dimensions)):
        print(
            f"\n=== MCA TOP CATEGORIES DIMENSION {j + 1} ==="
        )

        columns = [
            "variable",
            "category",
            "trips",
            f"dim_{j + 1}",
            f"contrib_{j + 1}_pct",
            f"cos2_{j + 1}",
        ]

        print(
            categories.nlargest(
                8,
                f"contrib_{j + 1}_pct"
            )[columns].round(4)
            .to_string(index=False)
        )

    return {
        "variables": q,
        "categories": Z.shape[1],
        "total_inertia": float(values.sum()),
        "expected_total_inertia": expected_inertia,
        "average_eigenvalue": 1 / q,
        "axes_above_average": int(
            (values > 1 / q).sum()
        ),
        "dimensions_reported": dimensions,
        "eigenvalues": eigen.to_dict(orient="records"),
    }, scores


def run_mfa(profiles, Z, metadata, weights):
    proportions = Z.T @ weights

    blocks = {}
    group_rows = []
    indices = {}

    cursor = 0

    for group, variables in GROUPS.items():
        mask = metadata[
            "variable"
        ].isin(variables).to_numpy()

        q = len(variables)

        local = (
            Z[:, mask] - proportions[mask]
        ) / np.sqrt(
            q * proportions[mask]
        )

        values, _ = decompose(local, weights)

        first = float(values[0])

        assert first > 0

        normalized = local / np.sqrt(first)

        normalized_values, _ = decompose(
            normalized, weights
        )

        assert np.isclose(
            normalized_values[0], 1.0
        )

        blocks[group] = normalized

        width = normalized.shape[1]

        indices[group] = slice(
            cursor,
            cursor + width,
        )

        cursor += width

        group_rows.append({
            "group": group,
            "variables": q,
            "categories": width,
            "first_eigenvalue": first,
            "metric_weight": 1 / first,
            "matrix_multiplier": (
                1 / np.sqrt(first)
            ),
            "normalized_first_eigenvalue": float(
                normalized_values[0]
            ),
            "original_inertia": float(
                values.sum()
            ),
            "normalized_inertia": float(
                normalized_values.sum()
            ),
        })

    combined = np.column_stack(
        list(blocks.values())
    )

    values, vectors = decompose(
        combined, weights
    )

    dimensions = min(
        CONFIG["dimensions_to_report"],
        len(values),
    )

    scores = (
        combined @ vectors[:, :dimensions]
    )

    # Group contribution to the global axes.
    group_contributions = []

    for group, sl in indices.items():
        contribution = (
            vectors[sl, :dimensions] ** 2
        ).sum(axis=0) * 100

        row = {"group": group}

        for j in range(dimensions):
            row[f"contrib_{j + 1}_pct"] = float(
                contribution[j]
            )

        group_contributions.append(row)

    contributions = pd.DataFrame(
        group_contributions
    )

    assert np.allclose(
        contributions.drop(columns="group")
        .sum(axis=0),
        100,
    )

    # RV computed from small cross-covariance matrices.
    names = list(blocks)

    rv = pd.DataFrame(
        np.eye(len(names)),
        index=names,
        columns=names,
    )

    for g in names:
        for h in names:
            Cgg = weighted_covariance(
                blocks[g], blocks[g], weights
            )

            Chh = weighted_covariance(
                blocks[h], blocks[h], weights
            )

            Cgh = weighted_covariance(
                blocks[g], blocks[h], weights
            )

            numerator = (
                np.linalg.norm(Cgh, "fro") ** 2
            )

            denominator = (
                np.linalg.norm(Cgg, "fro")
                * np.linalg.norm(Chh, "fro")
            )

            rv.loc[g, h] = (
                numerator / denominator
            )

    assert np.allclose(
        rv.to_numpy(),
        rv.to_numpy().T,
    )

    assert np.allclose(
        np.diag(rv), 1
    )

    assert np.all(rv.to_numpy() >= -1e-10)
    assert np.all(rv.to_numpy() <= 1 + 1e-10)

    eigen = eigenvalue_table(values)

    eigen.to_csv(
        OUT / "mfa_eigenvalues.csv",
        index=False,
    )

    group_df = pd.DataFrame(group_rows)

    group_df.to_csv(
        OUT / "mfa_group_weights.csv",
        index=False,
    )

    contributions.to_csv(
        OUT / "mfa_group_contributions.csv",
        index=False,
    )

    rv.to_csv(
        OUT / "mfa_rv_matrix.csv",
        index_label="group",
    )

    # Categories projected as weighted barycenters
    # of the global individual scores.
    coordinates = barycenters(
        Z, scores, weights
    )

    categories = metadata.copy()

    categories["share"] = proportions

    for j in range(dimensions):
        categories[f"dim_{j + 1}"] = (
            coordinates[:, j]
        )

        categories[f"contrib_{j + 1}_pct"] = (
            vectors[:, j] ** 2 * 100
        )

    categories.to_csv(
        OUT / "mfa_categories.csv",
        index=False,
    )

    supplementary_profiles(
        profiles, scores, weights, dimensions
    ).to_csv(
        OUT / "mfa_supplementary_profiles.csv",
        index=False,
    )

    print("\n=== MFA EIGENVALUES ===")
    print(eigen.round(6).to_string(index=False))

    print("\n=== MFA GROUP WEIGHTS ===")
    print(group_df.round(6).to_string(index=False))

    print("\n=== MFA GROUP CONTRIBUTIONS ===")
    print(
        contributions.round(4)
        .to_string(index=False)
    )

    print("\n=== MFA RV MATRIX ===")
    print(rv.round(6).to_string())

    return {
        "groups": names,
        "dimensions_reported": dimensions,
        "eigenvalues": eigen.to_dict(orient="records"),
        "weights": group_rows,
        "group_contributions": group_contributions,
        "rv": rv.to_dict(),
    }, scores


def validate_associations(
    profiles, Z, metadata, weights
):
    total = int(profiles["count"].sum())

    counts = profiles["count"].to_numpy(
        dtype=float
    )

    cooccurrence = Z.T @ (
        counts[:, None] * Z
    )

    frequencies = Z.T @ counts

    associations = []

    for i in range(Z.shape[1]):
        for j in range(i + 1, Z.shape[1]):
            a = metadata.iloc[i]
            b = metadata.iloc[j]

            if a["variable"] == b["variable"]:
                continue

            observed = int(
                round(cooccurrence[i, j])
            )

            expected = (
                frequencies[i] * frequencies[j]
                / total
            )

            associations.append({
                "variable_a": a["variable"],
                "category_a": a["category"],
                "variable_b": b["variable"],
                "category_b": b["category"],
                "observed_trips": observed,
                "expected_if_independent": float(
                    expected
                ),
                "lift": float(
                    observed / expected
                ),
                "probability_b_given_a": float(
                    observed / frequencies[i]
                ),
                "probability_b": float(
                    frequencies[j] / total
                ),
            })

    associations = pd.DataFrame(
        associations
    )

    associations.to_csv(
        OUT / "category_associations.csv",
        index=False,
    )

    supported = associations[
        associations["observed_trips"]
        >= CONFIG["minimum_association_count"]
    ]

    print("\n=== STRONGEST POSITIVE ASSOCIATIONS ===")

    print(
        supported.nlargest(12, "lift")
        .round(4).to_string(index=False)
    )

    print("\n=== ASSOCIATIONS WITH HIGH SUPPORT ===")

    print(
        supported[
            supported["observed_trips"] >= 10000
        ].nlargest(12, "lift")
        .round(4).to_string(index=False)
    )

    return len(associations)


def main():
    profiles = pd.read_csv(
        OUT / "factorial_profiles.csv"
    )

    assert not profiles.empty
    assert (profiles["count"] > 0).all()

    total = int(profiles["count"].sum())

    expected = json.loads(
        (OUT / "factorial_data_report.json")
        .read_text(encoding="utf-8")
    )["source_trips"]

    assert total == expected

    weights = (
        profiles["count"].to_numpy(dtype=float)
        / total
    )

    assert np.isclose(weights.sum(), 1)

    Z, metadata = indicator_matrix(
        profiles, ACTIVE
    )

    mca, mca_scores = run_mca(
        profiles, Z, metadata, weights
    )

    mfa, mfa_scores = run_mfa(
        profiles, Z, metadata, weights
    )

    association_count = validate_associations(
        profiles, Z, metadata, weights
    )

    # Weighted correlations between MCA and MFA axes.
    cross = weighted_covariance(
        mca_scores,
        mfa_scores,
        weights,
    )

    mca_std = np.sqrt(
        (weights[:, None] * mca_scores ** 2)
        .sum(axis=0)
    )

    mfa_std = np.sqrt(
        (weights[:, None] * mfa_scores ** 2)
        .sum(axis=0)
    )

    correlation = cross / (
        mca_std[:, None] * mfa_std[None, :]
    )

    comparison = pd.DataFrame(
        correlation,
        index=[
            f"ACM_{i + 1}"
            for i in range(len(mca_std))
        ],
        columns=[
            f"AFM_{i + 1}"
            for i in range(len(mfa_std))
        ],
    )

    comparison.to_csv(
        OUT / "mca_mfa_axis_correlations.csv",
        index_label="axis",
    )

    report = {
        "represented_trips": total,
        "aggregated_profiles": len(profiles),
        "active_variables": ACTIVE,
        "supplementary_variables": CONFIG[
            "supplementary_variables"
        ],
        "method": "Frequency-weighted factorial analysis",
        "mca": mca,
        "mfa": mfa,
        "category_pair_associations": association_count,
        "numpy_version": np.__version__,
        "pandas_version": pd.__version__,
    }

    (OUT / "factorial_report.json").write_text(
        json.dumps(
            report,
            indent=4,
            ensure_ascii=False,
            allow_nan=False,
        ),
        encoding="utf-8",
    )

    print("\n=== MCA VS MFA AXIS CORRELATIONS ===")
    print(comparison.round(6).to_string())

    print(f"\n[OK] Trips represented: {total:,}")
    print("[OK] MCA inertia verified")
    print("[OK] MCA category contributions verified")
    print("[OK] MFA group normalization verified")
    print("[OK] MFA group contributions verified")
    print("[OK] RV matrix verified")
    print("[OK] Original category associations generated")
    print("[OK] Factorial analysis completed")


if __name__ == "__main__":
    main()
