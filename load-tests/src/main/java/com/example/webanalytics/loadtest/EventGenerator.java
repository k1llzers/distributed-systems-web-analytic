package com.example.webanalytics.loadtest;

import com.example.webanalytics.contracts.proto.DeviceType;
import com.example.webanalytics.contracts.proto.EventType;
import com.example.webanalytics.contracts.proto.WebEvent;
import java.util.List;
import java.util.SplittableRandom;
import java.util.UUID;

/**
 * Stateless synthetic events (docs/04 §2): event {@code i} is a pure function of the dataset spec, the site ids
 * and {@code i}. Safe to call concurrently; nothing is kept in memory per event.
 *
 * <p>Defaults: ~90% PAGE_VIEW, 5% CLICK, 1.5% SESSION_START, 1.5% SESSION_END, 2% PURCHASE; 20 page paths;
 * site uniform or one hot site with {@code hotSiteShare} of the events; visitor uniform within the site; the
 * session is the visitor's {@code sessionLength} bucket of the event time (client-supplied session ids, no
 * server sessionization). Event times are spread over the run's UTC window, out of order.
 */
public final class EventGenerator {

    static final List<String> PAGES = List.of(
            "/", "/products", "/products/phone", "/products/laptop", "/products/tablet", "/products/watch",
            "/products/headphones", "/products/camera", "/cart", "/checkout", "/checkout/success", "/account",
            "/account/orders", "/search", "/blog", "/blog/how-to-choose-a-phone", "/about", "/contact",
            "/help", "/promo/winter-sale");
    private static final String[] COUNTRIES = {"UA", "UA", "UA", "PL", "PL", "DE", "US", "GB", "FR", "ZZ"};
    private static final DeviceType[] DEVICES = {
        DeviceType.MOBILE, DeviceType.MOBILE, DeviceType.MOBILE, DeviceType.MOBILE, DeviceType.MOBILE,
        DeviceType.DESKTOP, DeviceType.DESKTOP, DeviceType.DESKTOP, DeviceType.TABLET, DeviceType.UNKNOWN};

    private final DatasetSpec spec;
    private final List<UUID> sites;
    private final long eventScope;
    private final long[] visitorScopes;

    public EventGenerator(DatasetSpec spec, Sites sites) {
        if (sites.websiteIds().size() != spec.sites()) {
            throw new IllegalArgumentException("site count mismatch");
        }
        this.spec = spec;
        this.sites = sites.websiteIds();
        this.eventScope = eventScope(spec.runId());
        this.visitorScopes = new long[spec.sites()];
        for (int s = 0; s < spec.sites(); s++) {
            visitorScopes[s] = Ids.hash("visitor", this.sites.get(s));
        }
    }

    /** Scope of the event ids of a run; {@link Ids#sequence} with it gives the event index back. */
    public static long eventScope(String runId) {
        return Ids.hash("event", runId);
    }

    public UUID eventId(long index) {
        return Ids.uuid(eventScope, index);
    }

    /** Site index of event {@code index} (the oracle checks that the stored website_id matches). */
    public int siteIndex(long index) {
        return pickSite(random(index));
    }

    public UUID websiteId(long index) {
        return sites.get(siteIndex(index));
    }

    public WebEvent event(long index) {
        SplittableRandom r = random(index);
        int site = pickSite(r); // consumption order matters: keep site first (see siteIndex)
        int visitor = r.nextInt(spec.visitorsPerSite());
        long offsetMs = r.nextLong(spec.window().toMillis());
        long sessionBucket = offsetMs / spec.sessionLength().toMillis();
        UUID websiteId = sites.get(site);
        return WebEvent.newBuilder()
                .setEventId(eventId(index).toString())
                .setWebsiteId(websiteId.toString())
                .setVisitorId(Ids.uuid(visitorScopes[site], visitor).toString())
                .setSessionId(Ids.uuid(Ids.hash("session", websiteId, visitor), sessionBucket).toString())
                .setEventType(eventType(r.nextInt(1000)))
                .setPagePath(PAGES.get(r.nextInt(PAGES.size())))
                .setCountry(COUNTRIES[r.nextInt(COUNTRIES.length)])
                .setDeviceType(DEVICES[r.nextInt(DEVICES.length)])
                .setTimestampMs(spec.windowStart().toEpochMilli() + offsetMs)
                .build();
    }

    private SplittableRandom random(long index) {
        return new SplittableRandom(Ids.mix(spec.seed() * 0x9E3779B97F4A7C15L + index));
    }

    private int pickSite(SplittableRandom r) {
        if (spec.distribution() == DatasetSpec.Distribution.HOT_SITE) {
            double draw = r.nextDouble();
            return draw < spec.hotSiteShare() ? 0 : 1 + r.nextInt(spec.sites() - 1);
        }
        return r.nextInt(spec.sites());
    }

    private static EventType eventType(int perMille) {
        if (perMille < 900) {
            return EventType.PAGE_VIEW;
        } else if (perMille < 950) {
            return EventType.CLICK;
        } else if (perMille < 965) {
            return EventType.SESSION_START;
        } else if (perMille < 980) {
            return EventType.SESSION_END;
        }
        return EventType.PURCHASE;
    }
}
