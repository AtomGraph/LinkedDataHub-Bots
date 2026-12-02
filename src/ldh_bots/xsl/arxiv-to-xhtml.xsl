<?xml version="1.0" encoding="UTF-8"?>
<!--
Cleans up a section of an ArXiv paper's HTML (LaTeXML output) for a LinkedDataHub XHTML block.

XHTML blocks take Bootstrap 2 classes, not inline styles, and LaTeXML's inline CSS is written for
arXiv's stylesheet: its ltx custom properties do nothing without it, and its \resizebox boxes, pinned to the
scaled height around a transform only that stylesheet applies, let a full-size table overflow onto the
text after it. So the style attributes of XHTML and MathML elements go, and sizes, paddings and fonts
fall back to LinkedDataHub's.

Kept: SVG's styles, where a TikZ picture's stroke and fill live. The two declarations that change what
is shown become Bootstrap 2 classes: visibility:hidden (\phantom) .invisible, and an item's
list-style-type:none, whose label LaTeXML writes itself, .unstyled on its list.

XSLT 1.0, as lxml (libxslt) runs it. Figure URLs are resolved and rewritten by the caller: XSLT 1.0 has
no resolve-uri(), and lxml passes no node-set parameters.
-->
<xsl:stylesheet version="1.0"
    xmlns:xsl="http://www.w3.org/1999/XSL/Transform"
    xmlns:xhtml="http://www.w3.org/1999/xhtml"
    xmlns:m="http://www.w3.org/1998/Math/MathML"
    exclude-result-prefixes="xhtml m">

    <xsl:variable name="upper" select="'ABCDEFGHIJKLMNOPQRSTUVWXYZ'"/>
    <xsl:variable name="lower" select="'abcdefghijklmnopqrstuvwxyz'"/>

    <!-- a style attribute as ";a:b;c:d;", whitespace dropped and lower-cased, so contains() matches whole declarations -->
    <xsl:template name="declarations">
        <xsl:param name="style"/>
        <xsl:value-of select="concat(';', translate(translate($style, ' &#9;&#10;&#13;', ''), $upper, $lower), ';')"/>
    </xsl:template>

    <xsl:template match="@* | node()">
        <xsl:copy>
            <xsl:apply-templates select="@* | node()"/>
        </xsl:copy>
    </xsl:template>

    <xsl:template match="xhtml:*/@style | m:*/@style"/>

    <xsl:template match="xhtml:* | m:*">
        <xsl:variable name="own">
            <xsl:call-template name="declarations">
                <xsl:with-param name="style" select="@style"/>
            </xsl:call-template>
        </xsl:variable>
        <xsl:variable name="items">
            <xsl:for-each select="xhtml:li[@style]">
                <xsl:call-template name="declarations">
                    <xsl:with-param name="style" select="@style"/>
                </xsl:call-template>
            </xsl:for-each>
        </xsl:variable>
        <xsl:variable name="class" select="concat(' ', normalize-space(@class), ' ')"/>
        <xsl:variable name="classes">
            <xsl:value-of select="@class"/>
            <xsl:if test="contains($own, ';visibility:hidden;') and not(contains($class, ' invisible '))"> invisible</xsl:if>
            <xsl:if test="contains($items, ';list-style-type:none;') and not(contains($class, ' unstyled '))"> unstyled</xsl:if>
        </xsl:variable>

        <xsl:copy>
            <xsl:apply-templates select="@*[not(local-name() = 'class' and namespace-uri() = '')]"/>
            <xsl:if test="normalize-space($classes)">
                <xsl:attribute name="class"><xsl:value-of select="normalize-space($classes)"/></xsl:attribute>
            </xsl:if>
            <xsl:apply-templates select="node()"/>
        </xsl:copy>
    </xsl:template>

</xsl:stylesheet>
