"""Colocated smoke-test runner for target-rillet."""

from hotglue_smoke_test.vcr.target import VCRTargetTestRunner


class TargetRilletTestRunner(VCRTargetTestRunner):
    def module(self) -> str:
        return "target_rillet"

    def launch(self):
        from target_rillet.target import TargetRillet

        TargetRillet.cli()


if __name__ == "__main__":
    TargetRilletTestRunner.main()
