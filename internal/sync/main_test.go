package sync

import (
	"os"
	"testing"

	"go.kenn.io/agentsview/internal/db/frictiondb"
	"go.kenn.io/agentsview/internal/db/sourcedb"
	"go.kenn.io/agentsview/internal/parser/omnigent"
	"go.kenn.io/agentsview/internal/testutil"
)

// PageSizeForTest is the reconciliation page size while this package's tests
// run. A small page lets a few sources span several pages.
const PageSizeForTest = 16

func TestMain(m *testing.M) {
	testutil.PinZone()
	reconciliationPageSize = PageSizeForTest
	pollScanPageSize = PageSizeForTest
	omnigent.SetOmnigentChangePageSizeForTest(PageSizeForTest / 2)
	sourcedb.WatchReconcileSourcePageSize = PageSizeForTest
	frictiondb.FrictionMaxBytes = 4 << 20
	os.Exit(m.Run())
}
