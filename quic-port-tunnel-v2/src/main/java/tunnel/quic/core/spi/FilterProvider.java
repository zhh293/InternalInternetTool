package tunnel.quic.core.spi;

/** Java SPI 入口。配置按名称启用过滤器。R01 */
public interface FilterProvider {
    String name();

    Filter create();
}
