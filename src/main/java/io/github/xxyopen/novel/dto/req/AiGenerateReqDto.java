package io.github.xxyopen.novel.dto.req;

import io.swagger.v3.oas.annotations.media.Schema;
import lombok.Data;

/**
 * AI 写作 请求DTO
 *
 * @author xiongxiaoyang
 */
@Data
public class AiGenerateReqDto {

    @Schema(description = "待处理的原文", required = true)
    private String text;

    @Schema(description = "扩写/缩写比例")
    private Double ratio;

    @Schema(description = "续写长度（字）")
    private Integer length;

}
