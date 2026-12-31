subdir = src/gausskernel/storage/access/graphadj
top_builddir = ../../../../..
include $(top_builddir)/src/Makefile.global

ifneq "$(MAKECMDGOALS)" "clean"
  ifneq "$(MAKECMDGOALS)" "distclean"
     ifneq "$(shell which g++ |grep hutaf_llt |wc -l)" "1"
        -include $(DEPEND)
     endif
  endif
endif

OBJS = graphadj.o

include $(top_srcdir)/src/gausskernel/common.mk

graphadj.o: graphadj_provider.inc $(top_srcdir)/src/include/access/graphadj.h
