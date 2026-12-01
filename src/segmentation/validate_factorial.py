import json
from pathlib import Path

import numpy as np
import pandas as pd

from factorial_analysis import (
    CONFIG,
    ACTIVE,
    GROUPS,
    indicator_matrix,
    decompose,
    barycenters,
    supplementary_profiles,
)


ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "artifacts" / "factorial"

DIMS = CONFIG["dimensions_to_report"]


def weights_for(profiles):
    counts = profiles["count"].to_numpy(dtype=float)
    return counts / counts.sum()


def fit_factorial(profiles):
    Z, metadata = indicator_matrix(profiles, ACTIVE)
    w = weights_for(profiles)

    p = Z.T @ w

    X = (Z - p) / np.sqrt(len(ACTIVE) * p)

    mca_values, mca_vectors = decompose(X, w)

    blocks = {}
    first_values = {}
    slices = {}

    cursor = 0

    for name, variables in GROUPS.items():
        mask = metadata["variable"].isin(
            variables
        ).to_numpy()

        local = (
            Z[:, mask] - p[mask]
        ) / np.sqrt(len(variables) * p[mask])

        values, _ = decompose(local, w)

        first_values[name] = float(values[0])

        normalized = local / np.sqrt(values[0])

        blocks[name] = normalized

        width = normalized.shape[1]

        slices[name] = slice(
            cursor, cursor + width
        )

        cursor += width

    combined = np.column_stack(
        list(blocks.values())
    )

    mfa_values, mfa_vectors = decompose(
        combined, w
    )

    return {
        "Z": Z,
        "metadata": metadata,
        "weights": w,
        "proportions": p,
        "mca_matrix": X,
        "mca_values": mca_values,
        "mca_vectors": mca_vectors,
        "mca_scores": X @ mca_vectors[:, :DIMS],
        "mfa_matrix": combined,
        "mfa_values": mfa_values,
        "mfa_vectors": mfa_vectors,
        "mfa_scores": (
            combined @ mfa_vectors[:, :DIMS]
        ),
        "blocks": blocks,
        "first_values": first_values,
        "slices": slices,
    }


def positive(values):
    values = np.asarray(values)
    return values[values > 1e-10]


def ca_residual(Z, weights):
    # Independent correspondence analysis formulation:
    # probability table, row masses, column masses,
    # standardized residuals.
    P = weights[:, None] * Z
    P = P / P.sum()

    r = P.sum(axis=1)
    c = P.sum(axis=0)

    residual = (
        P - np.outer(r, c)
    ) / np.sqrt(np.outer(r, c))

    return residual, c


def svd_eigenvalues(matrix):
    singular = np.linalg.svd(
        matrix,
        full_matrices=False,
        compute_uv=False,
    )

    return positive(singular ** 2)


def maximum_error(a, b):
    return float(
        np.max(
            np.abs(np.asarray(a) - np.asarray(b))
        )
    )


def validate_saved_results(fit):
    Z = fit["Z"]
    w = fit["weights"]

    # Independent SVD on the full weighted indicator
    # matrix instead of covariance eigendecomposition.
    residual, _ = ca_residual(Z, w)

    mca_reference = svd_eigenvalues(residual)

    np.testing.assert_allclose(
        fit["mca_values"],
        mca_reference,
        rtol=1e-8,
        atol=1e-10,
    )

    reference_blocks = []

    for group, variables in GROUPS.items():
        mask = fit["metadata"]["variable"].isin(
            variables
        ).to_numpy()

        local, _ = ca_residual(Z[:, mask], w)

        first = svd_eigenvalues(local)[0]

        np.testing.assert_allclose(
            first,
            fit["first_values"][group],
            rtol=1e-8,
            atol=1e-10,
        )

        reference_blocks.append(
            local / np.sqrt(first)
        )

    combined_reference = np.column_stack(
        reference_blocks
    )

    mfa_reference = svd_eigenvalues(
        combined_reference
    )

    np.testing.assert_allclose(
        fit["mfa_values"],
        mfa_reference,
        rtol=1e-8,
        atol=1e-10,
    )

    errors = {}

    for name, reference in [
        ("mca", mca_reference),
        ("mfa", mfa_reference),
    ]:
        saved = pd.read_csv(
            OUT / f"{name}_eigenvalues.csv"
        )["eigenvalue"].to_numpy()

        np.testing.assert_allclose(
            saved,
            reference,
            rtol=1e-8,
            atol=1e-10,
        )

        errors[f"{name}_eigenvalue_max_error"] = (
            maximum_error(saved, reference)
        )

    # Validate saved contributions against independent SVD.
    _, _, mca_vt = np.linalg.svd(
        residual,
        full_matrices=False,
    )

    mca_contrib = mca_vt[:DIMS].T ** 2 * 100

    saved_categories = pd.read_csv(
        OUT / "mca_categories.csv",
        dtype={"category": str},
    )

    pd.testing.assert_frame_equal(
        saved_categories[["variable", "category"]],
        fit["metadata"],
    )

    columns = [
        f"contrib_{j + 1}_pct"
        for j in range(DIMS)
    ]

    np.testing.assert_allclose(
        saved_categories[columns],
        mca_contrib,
        rtol=1e-7,
        atol=1e-7,
    )

    errors["mca_contribution_max_error"] = (
        maximum_error(
            saved_categories[columns],
            mca_contrib,
        )
    )

    _, _, mfa_vt = np.linalg.svd(
        combined_reference,
        full_matrices=False,
    )

    mfa_loadings = mfa_vt[:DIMS].T

    reference_groups = np.array([
        (
            mfa_loadings[fit["slices"][group]] ** 2
        ).sum(axis=0) * 100
        for group in GROUPS
    ])

    saved_groups = pd.read_csv(
        OUT / "mfa_group_contributions.csv"
    ).set_index("group").loc[list(GROUPS), columns]

    np.testing.assert_allclose(
        saved_groups,
        reference_groups,
        rtol=1e-7,
        atol=1e-7,
    )

    errors["mfa_group_contribution_max_error"] = (
        maximum_error(
            saved_groups,
            reference_groups,
        )
    )

    return errors


def validate_expanded_fixture(profiles):
    # Small reproducible validation fixture.
    # Counts here are synthetic test frequencies.
    # They are NOT used as business observations.
    rng = np.random.default_rng(
        CONFIG["random_seed"]
    )

    fixture = profiles.sample(
        n=min(150, len(profiles)),
        random_state=CONFIG["random_seed"],
    ).copy().reset_index(drop=True)

    fixture["count"] = rng.integers(
        1, 6, size=len(fixture)
    )

    fit = fit_factorial(fixture)

    counts = fixture["count"].to_numpy(dtype=int)

    expanded = np.repeat(
        fit["Z"],
        counts,
        axis=0,
    )

    n = len(expanded)

    equal_weights = np.full(
        n, 1 / n
    )

    residual, _ = ca_residual(
        expanded, equal_weights
    )

    mca_reference = svd_eigenvalues(residual)

    np.testing.assert_allclose(
        fit["mca_values"],
        mca_reference,
        rtol=1e-8,
        atol=1e-10,
    )

    reference_blocks = []

    for group, variables in GROUPS.items():
        mask = fit["metadata"]["variable"].isin(
            variables
        ).to_numpy()

        local, _ = ca_residual(
            expanded[:, mask],
            equal_weights,
        )

        first = svd_eigenvalues(local)[0]

        reference_blocks.append(
            local / np.sqrt(first)
        )

    mfa_reference = svd_eigenvalues(
        np.column_stack(reference_blocks)
    )

    np.testing.assert_allclose(
        fit["mfa_values"],
        mfa_reference,
        rtol=1e-8,
        atol=1e-10,
    )

    # RV using expanded individual Gram matrices,
    # independently of the covariance formulation.
    names = list(GROUPS)

    grams = [
        block @ block.T
        for block in reference_blocks
    ]

    max_rv_error = 0.0

    for i, g in enumerate(names):
        for j, h in enumerate(names):
            A = fit["blocks"][g]
            B = fit["blocks"][h]
            w = fit["weights"]

            Caa = A.T @ (w[:, None] * A)
            Cbb = B.T @ (w[:, None] * B)
            Cab = A.T @ (w[:, None] * B)

            rv_weighted = (
                np.linalg.norm(Cab, "fro") ** 2
                / (
                    np.linalg.norm(Caa, "fro")
                    * np.linalg.norm(Cbb, "fro")
                )
            )

            rv_expanded = (
                np.sum(grams[i] * grams[j])
                / (
                    np.linalg.norm(grams[i], "fro")
                    * np.linalg.norm(grams[j], "fro")
                )
            )

            np.testing.assert_allclose(
                rv_weighted,
                rv_expanded,
                rtol=1e-8,
                atol=1e-10,
            )

            max_rv_error = max(
                max_rv_error,
                abs(rv_weighted - rv_expanded),
            )

    return {
        "fixture_profiles": len(fixture),
        "expanded_rows": n,
        "mca_max_error": maximum_error(
            fit["mca_values"], mca_reference
        ),
        "mfa_max_error": maximum_error(
            fit["mfa_values"], mfa_reference
        ),
        "rv_max_error": float(max_rv_error),
    }


def export_common_coordinates(profiles, fit):
    Z = fit["Z"]
    w = fit["weights"]

    for method in ["mca", "mfa"]:
        scores = fit[f"{method}_scores"]

        coordinates = barycenters(
            Z, scores, w
        )

        active = fit["metadata"].copy()

        active["trips"] = np.rint(
            fit["proportions"]
            * profiles["count"].sum()
        ).astype(int)

        active["role"] = "active"

        for j in range(DIMS):
            active[f"dim_{j + 1}"] = (
                coordinates[:, j]
            )

        supplementary = supplementary_profiles(
            profiles, scores, w, DIMS
        )

        supplementary["role"] = "supplementary"

        common = pd.concat(
            [active, supplementary],
            ignore_index=True,
        )

        common.to_csv(
            OUT / f"{method}_barycentric_coordinates.csv",
            index=False,
        )

        if method == "mca":
            saved = pd.read_csv(
                OUT / "mca_categories.csv"
            )

            dimensions = [
                f"dim_{j + 1}"
                for j in range(DIMS)
            ]

            principal = (
                coordinates
                / np.sqrt(
                    fit["mca_values"][:DIMS]
                )
            )

            np.testing.assert_allclose(
                principal,
                saved[dimensions],
                rtol=1e-7,
                atol=1e-9,
            )

            # Supplementary categories projected
            # in the MCA principal-column convention.
            supplemental_principal = (
                supplementary.copy()
            )

            supplemental_principal[dimensions] = (
                supplementary[dimensions].to_numpy()
                / np.sqrt(
                    fit["mca_values"][:DIMS]
                )
            )

            supplemental_principal.to_csv(
                OUT / "mca_supplementary_principal.csv",
                index=False,
            )


def weighted_correlation(A, B, w):
    A = A - np.average(
        A, axis=0, weights=w
    )

    B = B - np.average(
        B, axis=0, weights=w
    )

    A = A * np.sqrt(w[:, None])
    B = B * np.sqrt(w[:, None])

    return (A.T @ B) / (
        np.linalg.norm(A, axis=0)[:, None]
        * np.linalg.norm(B, axis=0)[None, :]
    )


def subspace_similarity(A, B, w):
    A = (
        A - np.average(A, axis=0, weights=w)
    ) * np.sqrt(w[:, None])

    B = (
        B - np.average(B, axis=0, weights=w)
    ) * np.sqrt(w[:, None])

    Qa, _ = np.linalg.qr(A)
    Qb, _ = np.linalg.qr(B)

    similarities = np.linalg.svd(
        Qa.T @ Qb,
        compute_uv=False,
    )

    return np.clip(
        similarities, 0.0, 1.0
    ).tolist()


def sensitivity_analysis(profiles, baseline):
    frequencies = pd.read_csv(
        OUT / "category_frequencies.csv",
        dtype={"category": str},
    )

    rare = frequencies[
        frequencies["rare"]
        & ~frequencies["supplementary"]
    ].copy()

    excluded = np.zeros(
        len(profiles), dtype=bool
    )

    for row in rare.itertuples():
        excluded |= (
            profiles[row.variable].astype(str)
            == row.category
        ).to_numpy()

    filtered = profiles.loc[
        ~excluded
    ].copy().reset_index(drop=True)

    total = int(profiles["count"].sum())

    remaining = int(filtered["count"].sum())

    assert 0 < remaining < total

    alternative = fit_factorial(filtered)

    w = weights_for(filtered)

    report = {
        "original_trips": total,
        "diagnostic_trips": remaining,
        "excluded_trips": total - remaining,
        "excluded_pct": (
            (total - remaining) / total * 100
        ),
        "rare_categories": len(rare),
        "production_dataset_modified": False,
        "methods": {},
    }

    for method in ["mca", "mfa"]:
        A = baseline[f"{method}_scores"][~excluded]
        B = alternative[f"{method}_scores"]

        corr = weighted_correlation(A, B, w)

        corr_df = pd.DataFrame(
            corr,
            index=[
                f"original_{i + 1}"
                for i in range(corr.shape[0])
            ],
            columns=[
                f"diagnostic_{i + 1}"
                for i in range(corr.shape[1])
            ],
        )

        corr_df.to_csv(
            OUT / f"{method}_rare_axis_correlations.csv",
            index_label="axis",
        )

        original_values = baseline[
            f"{method}_values"
        ]

        diagnostic_values = alternative[
            f"{method}_values"
        ]

        eigen_comparison = pd.DataFrame({
            "dimension": range(1, DIMS + 1),
            "original_eigenvalue": (
                original_values[:DIMS]
            ),
            "diagnostic_eigenvalue": (
                diagnostic_values[:DIMS]
            ),
            "original_inertia_pct": (
                original_values[:DIMS]
                / original_values.sum() * 100
            ),
            "diagnostic_inertia_pct": (
                diagnostic_values[:DIMS]
                / diagnostic_values.sum() * 100
            ),
        })

        eigen_comparison.to_csv(
            OUT / f"{method}_rare_eigenvalues.csv",
            index=False,
        )

        report["methods"][method] = {
            "same_axis_abs_correlations": (
                np.abs(np.diag(corr)).tolist()
            ),
            "first_three_subspace_similarities": (
                subspace_similarity(
                    A[:, :3], B[:, :3], w
                )
            ),
            "first_five_subspace_similarities": (
                subspace_similarity(A, B, w)
            ),
        }

        print(
            f"\n=== {method.upper()} RARE SENSITIVITY ==="
        )

        print(
            corr_df.round(4).to_string()
        )

        print(
            eigen_comparison.round(4).to_string(
                index=False
            )
        )

    categories = pd.read_csv(
        OUT / "mca_categories.csv"
    )

    rare_contributions = categories[
        categories["rare"]
    ].copy()

    rare_contributions.to_csv(
        OUT / "rare_category_contributions.csv",
        index=False,
    )

    print("\n=== RARE CATEGORY CONTRIBUTIONS ===")

    print(
        rare_contributions[[
            "variable",
            "category",
            "trips",
            "contrib_1_pct",
            "contrib_2_pct",
            "contrib_3_pct",
        ]].round(5).to_string(index=False)
    )

    return report


def main():
    profiles = pd.read_csv(
        OUT / "factorial_profiles.csv",
        dtype={"mes": str},
    )

    total = int(profiles["count"].sum())

    baseline = fit_factorial(profiles)

    errors = validate_saved_results(baseline)

    fixture = validate_expanded_fixture(profiles)

    export_common_coordinates(
        profiles, baseline
    )

    sensitivity = sensitivity_analysis(
        profiles, baseline
    )

    report = {
        "status": "passed",
        "represented_trips": total,
        "full_weighted_svd_validation": errors,
        "expanded_fixture_validation": fixture,
        "rare_category_sensitivity": sensitivity,
        "coordinate_validation": {
            "mca_principal_coordinates_verified": True,
            "common_barycentric_maps_generated": True,
        },
    }

    (OUT / "factorial_validation.json").write_text(
        json.dumps(
            report,
            indent=4,
            ensure_ascii=False,
            allow_nan=False,
        ),
        encoding="utf-8",
    )

    print("\n=== FACTORIAL VALIDATION REPORT ===")
    print(json.dumps(
        report,
        indent=2,
        ensure_ascii=False,
    ))

    print("[OK] Independent weighted SVD verified")
    print("[OK] Expanded fixture equivalence verified")
    print("[OK] RV reference verified")
    print("[OK] Factorial coordinates verified")
    print("[OK] Rare-category sensitivity completed")
    print("[OK] Original dataset preserved")


if __name__ == "__main__":
    main()
