import unittest
from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parents[1]


class Mat11RuntimeConfigTests(unittest.TestCase):
    def test_env_example_documents_participation_region_defaults(self):
        env_example = (REPO_ROOT / ".env.example").read_text()

        self.assertIn(
            "NARA_PARTICIPATION_REGION_URL=https://apis.data.go.kr/1230000/ad/"
            "BidPublicInfoService/getBidPblancListInfoPrtcptPsblRgn\n",
            env_example,
        )
        self.assertIn("NARA_PARTICIPATION_REGION_NUM_OF_ROWS=999\n", env_example)
        self.assertIn(
            "NARA_PARTICIPATION_REGION_HTTP_TIMEOUT_SECONDS=10\n",
            env_example,
        )

    def test_compose_exposes_participation_region_defaults_to_airflow(self):
        compose = (REPO_ROOT / "docker-compose.yaml").read_text()

        self.assertIn(
            "NARA_PARTICIPATION_REGION_URL: "
            "${NARA_PARTICIPATION_REGION_URL:-https://apis.data.go.kr/1230000/ad/"
            "BidPublicInfoService/getBidPblancListInfoPrtcptPsblRgn}\n",
            compose,
        )
        self.assertIn(
            "NARA_PARTICIPATION_REGION_NUM_OF_ROWS: "
            "${NARA_PARTICIPATION_REGION_NUM_OF_ROWS:-999}\n",
            compose,
        )
        self.assertIn(
            "NARA_PARTICIPATION_REGION_HTTP_TIMEOUT_SECONDS: "
            "${NARA_PARTICIPATION_REGION_HTTP_TIMEOUT_SECONDS:-10}\n",
            compose,
        )

    def test_compose_initializes_shared_nara_api_pool(self):
        compose = (REPO_ROOT / "docker-compose.yaml").read_text()

        self.assertIn(
            'exec /entrypoint airflow pools set nara_api 4 '
            '"Shared Nara OpenAPI request pool"\n',
            compose,
        )


if __name__ == "__main__":
    unittest.main()
