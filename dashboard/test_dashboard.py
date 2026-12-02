import unittest
from datetime import date

from streamlit.testing.v1 import AppTest

from data import (
    DATA_DIR,
    read_manifest,
    load_bundle,
    filter_demand,
    calculate_kpis,
    aggregate_demand
)

from modules import load_spatial
from operations import load_operations


class DashboardDataTests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        (
            cls.demand,
            cls.reference,
            cls.quality,
            cls.metadata
        ) = load_bundle(read_manifest())

        cls.spatial, cls.spatial_report = load_spatial(
            (DATA_DIR / "spatial_data_report.json").read_bytes()
        )

        cls.operations = load_operations(
            (DATA_DIR / "operations_manifest.json").read_bytes()
        )

    def test_01_dataset(self):
        self.assertEqual(len(self.demand), 60570)
        self.assertEqual(
            self.demand["trips"].sum(), 1552701
        )

    def test_02_reference_kpis(self):
        self.assertEqual(len(self.reference), 36)

        self.assertEqual(
            self.metadata["kpi_mismatches"], 0
        )

    def test_03_global_kpis(self):
        kpis = calculate_kpis(
            self.demand, self.reference
        ).set_index("kpi_id")

        expected = {
            "KPI01": 1552701,
            "KPI02": 973858,
            "KPI03": 968755,
            "KPI04": 1128557,
            "KPI05": 356055,
            "KPI06": 439115,
            "KPI07": 1828,
            "KPI08": 1045853,
            "KPI09": 148363
        }

        self.assertEqual(
            kpis["numerator"].to_dict(),
            expected
        )

    def test_04_calendar_filter(self):
        result = filter_demand(
            self.demand,
            "2025-06-01",
            "2025-06-30",
            {}
        )

        self.assertEqual(
            result["trips"].sum(), 678699
        )

    def test_05_combined_filters(self):
        result = filter_demand(
            self.demand,
            "2025-06-01",
            "2025-06-30",
            {"zona": ["C3"]}
        )

        self.assertEqual(
            result["trips"].sum(), 502105
        )

        dice = result.loc[
            result["segmento_comportamiento"].isin(["B0", "B2"])
            & result["start_hour"].isin([16, 17, 18])
            & (result["tipo_dia"] == "Laboral")
        ]

        self.assertEqual(
            dice["trips"].sum(), 91985
        )

    def test_06_electric_filter(self):
        result = filter_demand(
            self.demand,
            "2025-03-31",
            "2025-06-30",
            {"bicicleta": ["Electrica"]}
        )

        self.assertEqual(
            result["trips"].sum(), 973858
        )

        kpis = calculate_kpis(
            result, self.reference
        ).set_index("kpi_id")

        self.assertAlmostEqual(
            kpis.loc["KPI02", "value"], 100
        )

    def test_07_member_filter(self):
        result = filter_demand(
            self.demand,
            "2025-03-31",
            "2025-06-30",
            {"cliente": ["Miembro"]}
        )

        self.assertEqual(
            result["trips"].sum(), 968755
        )

    def test_08_empty_selection(self):
        result = filter_demand(
            self.demand,
            "2025-03-31",
            "2025-06-30",
            {"zona": []}
        )

        kpis = calculate_kpis(
            result, self.reference
        )

        self.assertEqual(
            result["trips"].sum(), 0
        )

        self.assertTrue(
            kpis.loc[
                kpis["metric_type"] != "count",
                "value"
            ].isna().all()
        )

    def test_09_spatial_integrity(self):
        self.assertEqual(
            self.spatial["trips"].sum(), 1552701
        )

        self.assertEqual(
            self.spatial_report["spatial_cells"], 1498
        )

        self.assertEqual(
            self.spatial_report[
                "filter_combination_mismatches"
            ], 0
        )

        keys = [
            "start_date",
            "zona",
            "segmento_comportamiento",
            "bicicleta",
            "cliente"
        ]

        expected = self.demand.groupby(keys)["trips"].sum()
        actual = self.spatial.groupby(keys)["trips"].sum()

        self.assertTrue(
            expected.sort_index().equals(
                actual.sort_index()
            )
        )

    def test_10_behavior_profiles(self):
        profiles = aggregate_demand(
            self.demand,
            ["segmento_comportamiento"]
        ).set_index("segmento_comportamiento")

        self.assertEqual(
            profiles["trips"].to_dict(),
            {
                "B0": 761710,
                "B1": 373229,
                "B2": 417762
            }
        )

        electric_share = (
            100 * profiles.loc["B1", "electric_trips"]
            / profiles.loc["B1", "trips"]
        )

        self.assertAlmostEqual(
            electric_share, 71.6201, places=3
        )

    def test_11_weighted_means(self):
        profiles = aggregate_demand(
            self.demand,
            ["segmento_comportamiento"]
        )

        duration = (
            profiles["duration_sum_min"].sum()
            / profiles["duration_valid_trips"].sum()
        )

        self.assertAlmostEqual(
            float(duration),
            16.75928,
            places=4
        )

    def test_12_quality(self):
        self.assertEqual(len(self.quality), 33)

        self.assertEqual(
            self.quality["rule_id"].nunique(), 11
        )

        self.assertEqual(
            self.demand["quality_affected_trips"].sum(),
            506884
        )

        self.assertEqual(
            self.demand["complete_station_trips"].sum(),
            1045853
        )

        self.assertEqual(
            self.demand["distance_missing_trips"].sum(),
            1828
        )

    def test_13_station_candidates(self):
        candidates = self.operations[
            "station_priority_candidates.csv"
        ]

        self.assertEqual(len(candidates), 10)

        self.assertEqual(
            candidates["departures"].sum(), 10696
        )

        self.assertEqual(
            self.operations[
                "station_analysis_report.json"
            ]["cohort_trips"],
            91985
        )

    def test_14_station_balance(self):
        self.assertEqual(
            self.operations[
                "station_top_net_outflow.csv"
            ]["net_flow"].min(),
            -854
        )

        self.assertEqual(
            self.operations[
                "station_top_net_inflow.csv"
            ]["net_flow"].max(),
            372
        )


class DashboardInterfaceTests(unittest.TestCase):

    def setUp(self):
        self.app = AppTest.from_file(
            "/app/app.py",
            default_timeout=120
        ).run()

    def assert_healthy(self):
        self.assertFalse(self.app.exception)
        self.assertFalse(self.app.error)

    def navigate(self, module):
        self.app.sidebar.radio(
            key="module"
        ).set_value(module).run()

        self.assert_healthy()

    def metric(self, label):
        return {
            item.label: item.value
            for item in self.app.metric
        }[label]

    def test_15_all_modules(self):
        modules = [
            "Resumen ejecutivo",
            "Inteligencia espacial",
            "Comportamiento",
            "OLAP y operaciones",
            "Calidad y trazabilidad"
        ]

        self.assertEqual(
            self.app.sidebar.radio(key="module").options,
            modules
        )

        for module in modules:
            with self.subTest(module=module):
                self.navigate(module)
                self.assertGreater(len(self.app.metric), 0)

    def test_16_global_filters(self):
        self.app.sidebar.multiselect[0].set_value(
            ["C3"]
        ).run()

        self.assert_healthy()

        self.assertEqual(
            self.app.metric[0].value, "1.128.557"
        )

        for module in [
            "Inteligencia espacial",
            "OLAP y operaciones",
            "Calidad y trazabilidad"
        ]:
            self.navigate(module)

            self.assertEqual(
                self.app.metric[0].value, "1.128.557"
            )

    def test_17_dynamic_dice(self):
        self.app.sidebar.date_input[0].set_value(
            (date(2025, 6, 1), date(2025, 6, 30))
        ).run()

        self.assert_healthy()

        self.assertEqual(
            self.app.metric[0].value, "678.699"
        )

        self.navigate("OLAP y operaciones")

        self.app.selectbox(
            key="olap_slice_zone"
        ).set_value("C3").run()

        self.app.multiselect(
            key="olap_dice_profiles"
        ).set_value(["B0", "B2"]).run()

        self.app.radio(
            key="olap_dice_day"
        ).set_value("Laboral").run()

        self.assert_healthy()

        self.assertEqual(
            self.metric("Viajes Dice"),
            "91.985"
        )

        self.assertEqual(
            self.metric("Viajes del escenario histórico"),
            "91.985"
        )

    def test_18_empty_interface(self):
        self.app.sidebar.multiselect[0].set_value([]).run()

        self.assert_healthy()

        self.assertEqual(
            self.app.metric[0].value, "0"
        )

        self.navigate("Calidad y trazabilidad")

        self.assertEqual(
            self.app.metric[0].value, "0"
        )

        self.assertEqual(
            self.metric("Viajes con incidencias"),
            "N/D"
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)
