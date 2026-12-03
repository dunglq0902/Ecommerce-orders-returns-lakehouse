package io.shoplake.source;

enum SourceProfile {
    TINY(5, 3, 3, 10),
    DEVELOPMENT(1_000, 100, 10_000, 50_000),
    PILOT(10_000, 1_000, 100_000, 500_000),
    STANDARD(100_000, 10_000, 1_000_000, 5_000_000);

    static final int ITEMS_PER_ORDER = 4;
    final long customers;
    final long products;
    final long orders;
    final long defaultHistory;

    SourceProfile(long customers, long products, long orders, long defaultHistory) {
        this.customers = customers;
        this.products = products;
        this.orders = orders;
        this.defaultHistory = defaultHistory;
    }

    long snapshotRows() {
        return customers + products + orders + items();
    }

    long items() {
        return orders * ITEMS_PER_ORDER;
    }
}
