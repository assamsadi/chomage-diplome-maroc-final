# ============================================================
#  Observatoire « Diplôme et chômage au Maroc »
#  Backend : Apache Spark (Spark SQL + modèles MLlib), secours SQLite
#  Données : HCP, Enquête nationale sur l'emploi (data.gov.ma)
# ============================================================
import glob, json, os, sqlite3, time, zipfile
import altair as alt
import pandas as pd
import streamlit as st

DOSSIER = os.path.join(os.path.dirname(__file__), "data")

# ---------- Palette (validée pour le daltonisme) ----------
BLEU, VERT, ORANGE, GRIS = "#257de0", "#2a9d8f", "#e0621b", "#9c9c9c"
FEMMES, HOMMES = "#c2417a", "#257de0"
NUIT, ENCRE, ENCRE_DOUCE = "#1d1d1f", "#1d1d1f", "#6e6e73"
COULEURS_DIPLOME = {"Sans diplôme": VERT, "Niveau moyen": BLEU,
                    "Niveau supérieur": ORANGE, "Ensemble": GRIS}


SLOGAN_AR = "وا الخدمة… الخدمة فين هي الخدمة؟"
SLOGAN = "Wa lkhedma… lkhedma fin hiya lkhedma ?"

# ---------- Logo ----------
# Photo choisie pour le logo (recadrée sur le visage, encodée en base64 pour tenir dans app.py)
LOGO_PHOTO = "/9j/4AAQSkZJRgABAQAAAQABAAD/2wBDAAUDBAQEAwUEBAQFBQUGBwwIBwcHBw8LCwkMEQ8SEhEPERETFhwXExQaFRERGCEYGh0dHx8fExciJCIeJBweHx7/2wBDAQUFBQcGBw4ICA4eFBEUHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh7/wAARCAEEAQQDASIAAhEBAxEB/8QAHQAAAAcBAQEAAAAAAAAAAAAAAAIDBAUGBwEICf/EAEgQAAEDAwMBBQQFCAcHBQEAAAECAwQABREGEiExBxMiQVEyYXHRFBUjgZEIFkJVkpOUoSQzUlNyhME0RFRigoOxFyUmNXTh/8QAGwEAAgMBAQEAAAAAAAAAAAAAAgMBBAUABgf/xAArEQACAgICAgEEAQMFAAAAAAAAAQIRAwQhMQUSEwYiMkEUUaHhFSNSYYH/2gAMAwEAAhEDEQA/APG5YeHVpwf9JozcOU4Mtxn1j1S2TWoxdOSLlo68ahRLZbatqkJWhRypW48YFNbBHvrk+VZrW844SwXCEu93gYzkHyNV1nv9Fx6tfszsW+cf9yk/ulfKh9XT/wDgpP7pXyr1JphTyNNW8OyJa3u5Ad74ncFfHz+NSAcc/vHP2jTPcrSh6ujyZ9W3D/gZX7lXyrv1XcvK3y/3KvlXrQOujo64P+s0C89/fu/tmo+QGjyYLTdD0t0w/wDYV8qH1Tdf1bN/cK+Vesu/f8n3f2zQ7549XnD/ANZrvkJ9TyYbVch1t8sf9hXyrn1bcc/7DK/cq+Ves1vOJBPer/bNT+lNH6j1GpLsdmQ1Bz45LhISB54z1ofnSAk/VWzxg1aLo6vY3bZq1eiWFE/+KcDTeoT0sV0P+Tc+VfTPQFvtGmIzzoLbTSPCqU85lbh/0FWCFqGRc57KLbAWuCT9pIcO0Ae4edUtryE8CtQsVh2MWV0pHys/NrUPlYrr/BufKh+bWov1Fdf4Nz5V9ZJs2LDKfpUxtsuEJQlSgCT7qcKCx0zisWf1Nlg+cP8Af/BdWKL6Z8k/zb1F+orr/BufKh+beov1Fdf4Nz5V9Z3e+Dai0lSl44BNQl6lSbTY3rjJWtZaGS2F812P6my5HUcP9/8AAf8AHilcpUfLJWnr8lJKrLc0gdSYjnH8qQTaLqo4TbZqvhHX8q+i1w1zGu9hftsguRA8MKVv5x51jus7exAktqss995lfJIWQUn7q2tTdz5/yx1/6YvkPJYNOLafseTl2S8IHitM9PxjLH+lGTp++qG5NmuRHqIq/lXo566XFLYbdnSlJHkp1XzpW36nv9scTIhXKe3tPBDytvw64q1m2o4lcjHwfUnzSUY4/wC55u/Ny/npZLmf8o58qH5t6g/UV0/g3PlXvDSGudSyrfFmX3vVwnSEpltKOUn0UBVxZ1a026G3pqynPtIePH86zI+dxOfpR6rFCWSHvR83Tp2/g4Nkuf8ACOfKh+bt/wD1Jc/4Rz5V9QYssyW97MxbgPo6TShdkDjv3v3hrXx5lkVohqj5dfm7f/1Hc/4Rz5UPzev2f/pLn/COfKvqKHXvN5794fnXQ88Dw87+2abaBs+XI07fz0sdzP8AlHPlXfzb1D+orp/COfKvqOH5H/EPfvD86Ml9/wDv3v3h+dFR1ny1/N2/fqS5/wAI58qA07fz0slzP+Uc+VfUsOveT737Zod+/wD3737w/Ohs6z5bDTOozyLBdcf/AI3PlXDpzUA62O5j4xHPlX1MS/IJ/r3v3hoGQ/n+ud/bNR7Enyx/N6/fqS5fwjnyoV9Te+e/vnf2zQogfY8DashwtGQUWxxz6a9d7MxJUWl5QFlWRn7qin5BlMOuQEmI7KeZiq2nkIIA6/Gu6mzB1SwzcUhbP1Y2lIPJCSOMe+o+O3LXp99cYFbqZKNqwcbMHwmqcVRsPo3qOwIdsj2w/SN8BPcKL48Rx5/CigjpmjuInNRY31k4Vy1sJW8onOVEU3yc9aZRnTfIrQoiSaMk5zUWDYYVwblupaaBW4ogJSBkk1xSsVqPZJZbdFt41DPYS9IWvbGCuQnHVVI2MqxQcmNw4/d0PNB9lsaPHTftYOBthtPefRc8YH9o/wClPNY6ykTUiHZ21QragbUBKdhWn4eQ91aG6lq8MNsSQosk5WjyV7jUHr1GnbVFTKnx0qWBhlhtOCa8nr+Ylk3FD9Gf5/WmtSXq64MtFxWgo78KeShW4IUTgmpK76+vsphMaJtgtJGPsup+/wAqhZ85M6Sp5MdDCD7KEjoKZuKAr6HHDCcU5I+Ex8pt4ZOMZhzdJ6piJb0hx55tYUlThzgirRbu1PUEKYXpRRLbUMd2rgVS3nAB1qNkvjPWlZNDXn3E09P6g8jjfEzTb1203ByIpmDAajPEY7wndj4Cs0u2qr5ce8Eme+tKzkpKuKjHl5UcedNXTil49DBjdqJpZfPb2wqnMTkvSXPbfWfvpotbqerij99LunjrTN5VWfWKRUU5z/Jk/p286RjN93qO3SXlE43tnjFapZbRpa42ImyOtKjPDKWn0+IKrz1MxuCuuKtll7RrNbbZEtj0KQyptYy+Oa8l9QaOXOrxnu/pLLqY5+uZFuuB1BY7mr6mYaVDSrZIijJSoeuPWkrzFZeCp8RSozzXicaJ9ofOhJv8O9XhpnT9zStZZ3FROPEKq0iLqBU6Q89Lw7g8g8E+leVxa+SDSkuj6Y4YZw/2y1M3y5W5pEm3yVNu8bRnIJ94rRezftEt2qwu3S0iFd4/DrC+N/8AzJ9Qa8+QNSS0qfZnNNp7s4I880/urqjHj3S0v9zPSA408g4II8j7q9Lp7UoKjPya6bo9VKSRXAKpPY9r1jWVkDMwJYvMYbZTOep/tD3Ve0o5r0GDMprgz8kHF0wqU10J5pTAFGSkZqwKCJR1obKW21w1xIiEqFFNOAOKHdj0qCRFKTihS+wUKIE+dGqos5V1YmXCWhTyoaFsJ25BQOMVH2dLLtxdVMU7ykqQ2gkJWvyGBUtJlW9pJYmJfQuMwphOeSVZ/kKS0g/Jjz03aKwlb0JxDraVjKVkHpVHG3JmvLo2paA1GitpW4f6OgqDnVKsciigUebOkXK4yZ0loMuvqDimwMBBIBxRB7NWJmdP8gGupJzXPKgKU3QI4jx1SXO7ScKPTNbh2U29pNjgtTFJG1JKUHzUTWNabZXIuzTSM5UR0r0vpe1QWGGFBlCVx2xk56HHWsDy+y6+OP7LuBKK9mSbaosGG5LlOtstNgqUtZwEisg7TtX2/UDrTFsQpbbWR3qhgK+FVbX2prne9S3COp9bcNDpQhlKvDwcc1HR0pQ2MAHHQU7w3g4wrPkPnH1b9UNe2rh7fYukkJ5pvIeA4pfuHi0XnlNxWE8l147R/OoKdrPTNuX3NuZk32cePsmyGwa9bLNFKj5vq+O2NiX2Rsdv94v2Umma4clefAoD1xTJq666uRK4Gn2ojSvZU4Oa6rTfaJcE5kXJEdP9lCaqT3YxPTav0rvz6jQs7CWjlS0j4mmMnu0HG8H76cM9l1/kqCpl9eIPXFP2ex1av6y8yvuNJfkEbOP6M3atlcdUlQ8PJpq806U7ghWPhV1/9IGG0c3iaT/jpCR2ZusoP0a+yknyCuRQvyECwvpHdiZ/IyOFCouW2F5q6XXQuo2eWJcaWnz3ApVVRu9tvtvJMu1PpSM5Ugbh/Kh/lQkR/o23rvlEXGkSrVcmpsZxSC2rJ2+npV9vHaTaZNuQ1DZdTK43KWnAzVFiMTLkFphxnHXE9UAc/hUdJhyo6ymVEdZVnkKTiszajiyM3vHbm3rr1adGpzYdtu0RqbJAZUpsKLrfQk+tQ0dZt1wMNbwcYUnLSweKrNoulxtSECQlcm1up2qSeQKnbBLh3mDJjKSGnG+WCTziqHwKLuLPU6+/HJ+XA6t9/uWkddWm/RARG70IlbfNBOCD91eyYMpifCYnxVhxh9AWhQ8wa8RTC9OtDsUf1iUkffXoj8ke9PXXsvctkx1S5VqkqZO487TymtXTlVDtmEZK0a2eoo6DRu7oBGDWwkZZ3FDbxRh1o25PrUtHBAg+lHCfWgtwAcGkVyEpHNQSKEc0KZLuLaVYxQqLOPnncm2XZc5Nxc76QSFNLR0PxqT0O41Ilt2wNht1t5LiVHo5g52/yqvye4kNuzGXA2pJH2ajyfhTi0z1M3u2LS2UBUtoKIPUZqjh7NWbqJttylCXdJUkNd13igSgeRxSO6jzthuUtTadqS6SB6UkatTZmz7FEqrpVxSYNG64HmaTJgo03sPt0V26GbM4QhWQVdOKgO0HW02RrO7NWO4OpgBYSkoUcEjg4ptddRr01Yo9tijEiZH2lYPKSrj/AFp3oPs6fm6hRaHjsQzGTIluqGMbufxrz+x6rOnIqeRy5ZYvTD2yIsMN+c6XCVEqOVuK/mSaK/dnHrqLRpWMbrcAdqnQMtNH1zT/AFS85rbVrmjdDpMDTlvV3U+4NjxSFjqlJ9PfWsaQ0xZtJWxuJbYqEFKRucIypR9Sa2X5BRglE8v4/wCiZ7Ob5dllAtPY7Pvq0zta3Z+So8iMhe1CfwrQrLoLTlmjhEK2sN489gzUv9Y4NEkXDcnCetUZ7cpH0jR8BraiSghm/bo6MhDaRj0FMn2EI6YpaRJWScmo2W+pQ4NVpTkzbjhhFcIN9nny/GjqdQhHQVGoUor6mlXidvSgtjXFf0DPyARio6SvPTpSq800kHANCwfRDCU5zjNMnEhXBAPxFOXhknNIKGKm2KyYYS7RBXGzx0SkzoY+jSk/pt8Z+Iqu36eoB5vUbAfZe4TISgeCrlPV4TjyqBuDSJTS2XkhaFDBBoeWVJa2L/iVuDaYCrS7CYX9Kiu5KHB0ST5VQ9r1lvJUNw7pf4irC+9P0XOXKjpMq1PK+1jnqj3ppW+G3Xe3tzbcvvAo5UPNPuNPxY5Qd3aMrf0163BEPGvJN+DzSNsd/wAKknyPrWz/AJJk1UbtE1FZhgMy4iZCBnqpJ/8A7WNuQ24dwjnbhh8AJUfI1qH5OalRO2K3JUCC7HdZV6kEVZjlSkqK+n7yi1I9V4xXQnJpwW/EfjRggCvQQ5ViJdjZbfupJSMdOtPljOOKIW6IEjHs4NMXycdamJLXFRcpvGaCgkQ8jPemhS77eXDkUK4k+dLjidpSkAe8VMaVWqZe7PA7kLKpiCkgc8c1ARhveAJwn31e+zKQ1a+0fT0m3LY+nMST3n0nBZ2EY6HzqliVSNOfRpz7gckvr24+0II+FEJpxeY4i3OUgKC8uqVuHQ5OaZZp8+zOfYrkUowAp5I99NxSsQlUhKfU4pUv6siiN1HOVde0WxWpslWX0FQ9EpOa3btHvcy3acTZLOhLV81GtLIeQOW2RwT7uKwrs+t4c/KNU1KJKGGSoE+XFaHpe8K1L2mXq8q8cOAr6FDz+jjqRWBvw9siaL/jNVSlczSNDWO26T0+zbISUlSB9o6R4nFeZNS63e9PJqPjK3JzTlvJOBS10bvqk+BT6LuORRXI6kipKE0SMk8U7WyyE+JSaZGNhuaXBWXo6yM4qNlMK5xmrROcjJRgKTVfmvoSo4Nc0Mi7GsaOQcqp0uKlSfKmf0xOeFV1E0Z9qgJs5Ii7AcVFyW+TnFSMuckI61CSJiSo9K6iLEH0YJFM3BjNPFLCxkU2eSfSuaBmyMl9DUPIGFmpuS2rBOKipCPEcipiVpFd1BHEiG6haQQRjpWUNyZulrusxjmM6dq0K6YNbbIaC0KSUjBFZZ2hwe6XkJ4NXcTpUV5P27JyUmPc7VGERaVltQWMeXrWg9likMdsOnHEq4eSoEg+e2sT0Dc0wZTrDxBStBCM+tah2SKkI13ph10YV9YbAfVJzSZx9ZlVQUbo9oEcn40bb7qM6nDih5ZpRtAIr0uLmCMeXYkEj0rhSKcbAK5sBNGAMJDfhPFRMxGM5FWJ5A21Dzm85xXOwkQTqPGaFLup8ZoUAZ89L7Hs/wBS2e526Rl5xPdSm+mFDzp32ZxLbP1vaoc9hbxelhKQFbeMdc1WDHWxJcjJBUjvPB7x5GpnSExmJqy1SJCHO4iSe8cU2PECBwKrpcl+fRuF3Q2zcJDDSlLQ24Ugq64BpniuJlCWVSk9HVFQ+80M0UmUmjtLQuHkqz0OaQFOGANwxSp8xYUVyNIFyZY7Q7reWykOsw1An37amuwtSvzfL5VlciSt1Z9STWYy1rizdTuFz2WsYB65FaP2BlS9Kwtx9on/AM1izxOm2buvUVwbvbhlgE+dPEgp560lFZUGGxwDiuTr5abQ3ulOhxwcbUmk+pZ9hV+bKbb+yQahJdzlEkLUoVFX3tQjpyhphtCOmTVXldotvf8AaLec+RpqX6O+Qtq7i5nBVTaTM3jGeKprmror/wDVqB5p3GuaXUbt3NDJDIzJZqUsvKGeBSqZPixmoeK7ueVzR5DwQrqKWF7EpJf3Ixu60wW40k7lrSPXJqDvN0WmKvuz4gDjms1ul4ubjqk96sDJ4ooqxMp0bA7qK1xQQX0FXuNR7+qoahuSMj41jf8ASXDkqUTUla2ZCj4lKx5CmfGK+SzSk6lhPK2KG3PvoOTIjw8LiaqDMRWASM09ajnjFco8guVk4cKHHNU7X9v7+EpSRyM1bIHsYPWml8ih+K4jA6U6ID4PPaXi3MU2ThSTgVv3Yqs3PXOk2G8FSJAWoj3DmsA1ZGXAvriOQM5FbP8Akk3qK32n21Mx5DaG0OEKUcAEpp2fFaTK0n2e6XuXSR50q2nimsWVGmEuRX23kjglCs09SPdWrqz9omRkVMGK5ij4zXdtWhQ3ePhqMlpzmpR5PFMJacDpXBIhHkfadKFOHOVmhQUibPmjGkutsxLw44l1TbiQWyPIGrHZblAj6qnupaQ5GmRFONo6+M+lVZLgdtjTIKe4j/aODzVzzWm6b0vFjATHoTanHEIet7qXQpKmSOQR5EVXRem+CyW0bbfHSRghpOR6cU4pJKudoHSlB0oWV2dpVo8ikqM2eaVNcEozDVCTCcv43Hc6QSM+Va/+Tu3/APGLfnkDJP41mXa7EQhj6Y0MKUAlZHnWqfk0JLuimnySe6yj4VVyKoGvrytF31bq+dGdVCigNhHG4dTWe3G4zZbqlOOKUo++pzUqg9cnlE/pVCuSIDPCiFLx0qj+yzZVL1AmyM7XF4PPWoI2uW0sglVaDOmx0xtyi0jjjKgKrM25BSiG1Mq+ChTlDgBzGcBp9kglRqx264OtgDcarP1mAohaAPvpRq6NB1KfU+tLmhsGaZYn1uhSlEkkUe6urSCaLphrMdCgOCKfXSN9mTjyqsNoplxlEAg1XLi42AVkDmn+qpP0ZwgfjVPudwK2TtPIp+NC5IdoklbmE461KMyFsjcHW0f4jis/uL9zbt5lsbkthWCsCoRCrnLb79bzqkE43FXnV6GFSVsrOVGwJvcxvOHmHB6ZFSVrvyJKghTYSr41QWdLxWLA3NkXR1EtadyUbqX0m3MEkBbilIB4zS8mOMVwSuTV4b2Tx50+2BwYPnUNbNxxuqbjqAViq0Z8ktGIdtFqMa4MyEoO1eQTUBo2PNXdI/0NS21lWNyTjA862rtRsKbvp9SkJ+1aO4VTOzaE00ourSN6Tjmr7neMQ4Wzcvyd7xdIvabEs30tx2NIhqLyVqJyQMg/GvVWB6V5B7IZCbd222JZOESWltZPrg16+Tgii8dK27KO9jUXwdSnJo2011AwKNWuZwgtvPlTOWzlB4qSwKTeQCg1JyZWXmsOGhT2S19qaFDTDs+VTaR9EeUnICicD3ela12cqnOaWgSnbU4zHbCmESiThZ9KyTfiNtHrWy6J1DcJ3Z4qO6+2qLHkpS20ABtOOtVkXchNp4o4V6UmFZANDdQNCBbcKMnkikAc0cKAHNDIKK5H+vNO6duHZLOmplOruzI3hsHgYqV/JVHedm8k4HhfXxms91dMcZguIbdKe8QQRnr7q0P8lEd3oOaCMFUtWfwqllf2NGtrx4BqppxuW+vkDcTWLXy9XJF3XHj5BJICiOPjXprU1salLVuRkK61let9KNpw8wjnzIFU8ckpclqjB78b0u4JjypjjpUeMKO2pbSloim4Fm6S3G0lOQps9DVqXpdbzhW4CD5EipW26SiNqDj6iePhWg8ycaK/pKyoyUqjT1swluyGM+Eq5NTNltkiS6hbiNoz086sUi1stpCIzYT91TFhszxKVucCqOWRZxqi8aRjhMJtJHQVJ3hpIjEgeVc04xsj7fSnV4QfoqhVZss19pj+qbeZKlHYcDpiqz+bxd/SrTZbCVLVkVDyYKm1FTfSijKhUkVEWoNxFxFt72l+0DUM7ptpo4aZWlAOQM8VoTSWVcLWEq99OEQHF9ChSasLOIeOzO02p55Q70qITwAaslhtgaIUU8AcVZ0WlkEKcx8BTtmK3wlCeKiWZMJYxGE3hIIFOULwsU5DAS3xgU3KcLzSF2F60OZgDkJxBGcpI/lWTW536DeH2AcJ7w/+a1J13DZBrNNRwy1eFup4yd3FW1L7RHr9xo/Z/sma80w4VFK25YO4V7DbcJVgHIFeH+yq8Jt2ubG/I5ZRJSFZ8ga9mx1pdc72K8FIIzjNO8ffsyl5FdE625xgmlQc1FocUMZPNOmXScVtoxqHdFWUhPiOBXQcikpKNyKI4aPBBcJzQohQocZoVwR8mVq8W01oPZ5arlHt73fR32W5i0qjqUk7XAOpHrWavvd4rP8A4rcOyW9XZ3SMD6wfZdgQXVCMVHK0A9Un/SqqXBdysmScKx6UYHiuyFBb61DzOaKk0uXAoMk4NN7jLbiRHH3VbUpFOM1X9YkutMQ09XXBn3ilSdhw7I+El+/yFPOpUhkf1YPnWu9h60WyHMt6CAC4F4qk2uOllTLaEhKUjGBVo00h233RUhI8JTgjNUM3CNnX6NjS21Ja8Qzx0quXeFFS4pt1slNL2C6oUsJWoZ95qyOvWiW0WnkJKiPaFUrLCRl060W9RJSnZnpUTLiRWR/axV4vdvZbeKWTuSemKim7ShS8upyKn5GOWNdlUhwFyZAKUYbHnU9HYDRSgVKyG2I7O1CQmoFid381TTQ3YOOKBuyVAu+nI5UjGKXvrAQwR14qT0tFCICXV8ZFJX/YoKGa4JmbTwEPHPApn4FHGRTnU6Fl0hvP3VXVCU2d5KsCuFpWTjlpjS0ZKAFDzFJM2h1g+BSiPKl7JNLqClRziphJSRmoJoh0xlZwvIp0A20MAilZAABIqOeUrJ5riZJCrz4OR5U0KsnmuKJxXKKL5ESCvqHSqbrDwyW/VQ4q3Pdarki0u3HU6XXj/R0ADBPWrFif2c0LbpM/UcCM2wtSlLByB099entO3KbapSY8gK8IAOehFV/sItFtbj3WYGGy8CltC8cgY5q43COymSWHBle3KVY/lWhpQozd2Vlwt8xuXHDiDk+YqQY6Zqi6aedjO7wollzjB8jV4hq3spOa1EzLY+bo6hkYojZ4o9MIY2WjxdKFKK60K44+TDlhkm+ogwW/pQfQVxiOO8Rzz+FWvRsRmdp2zWaPPUidMvK+/ZTnLbaB1NUm0ynUXSO4qc7GDfhS6Dyge6rH2aX60ac1QmddojswNL3MrbVjCs9T6giq6L2Q1mQA2+ttJKghRSDjriipXzT7Ut5hX67uXW3RExIz6UlDSeg461Go60qQoXCqhrojvbzEz+ic1LnoKYSE/wDuCFny4qvIZj7JiEUpmMlfCd4yavt1t/0WMh5AGFpBBHQis7BymtB0leoNx06u3T3iJDQwlR86qZY2jSwTI5EpxpXCjUhHuD6k+2fxqMebG7wkEA0eOsIFZ0lRowLFDkLVy4on40s5ISPOodmR4eDRH5Bx1oUPRzUE8IjrCVHNE0HCZ7p2W6rxFfGahLg+qTI7scjNP5QlwbYVRUkjHIFcuQmX06hSw33CVp46VHyLuHwcq/nWKvXy+CcSQVIB5Bqbh3wqZJdKkK9KKgGi43JxtaiSRTCV3Co5G9OcZ4NZ9cpVzuUxQTLcaj+QQafwUymwltClqz1JNFXAK4LBZ1lEhzHQVOtSATjNQkFktNZUPEetLoJQrNDRzZLuK3CmL6TupVl0LQK4sedQBKTY1xyeaKaO5waTJxRIUwj1NmgpMjcKcr5FcipK14CSfuqzCNiJM1vsFkoS1cGHlJTlQUnJ91X27MoXKbkNkfZHxe8VkWnrRcrey3cIb+1weIo6g1p2m7n9aR32n0FmQhGCk+fHUVr60PVGVsytj1hLaY5DXRS8pAq328FEZAI5xVQtDK0vNtq5CTVyZUFJGOlW0UWxyhRAoKdNJpPlRiM0dgWF72hQxQrrJs+RjrZbcUhXVJxXULSlsuZ5SfOjOEqUVY681Ix7q6NJTbIYjLiHZCZCXtgK0EDBGeuCKrI0Z8G3vMtsR4SGSkoVEaWCnocpFJo9qq/2dh0aNhd6tSuFbSTnAzwPhVhQMGol2V2KU2lDCgcc9acZ4okgDbmkT5YcHTG0uV3EMuKIGKX7P5iVyH2JLw7187m0nriq9qaSEsJTngHmoJRuMd4X2O53bsbCmkY4UBVeSvgu4pUbwhgsgtr9r301fKkK4PFU/T/aZGv1wisyY64zruGyop8O70zVvmHC8VQzwcezTxSsWjunFJTZISkjPNItrOOOlN525XSqg8LZ099cNyumc1dy0lUXYoAjGOaq1obQ24lWOfOpS7ajt1tQG1ud47j2EeXxo12E2M51lZUsrDe34CoaVZ07/ZOPhS72rnXeGYyUj3mmytSyM4VHbzTlFgtnWrRgZQj408YgLQoEpAAqNXe5j3CFBtP/ACiiCdOycProvQiyf2Y60k7x0qFTd5SFYcIWPfTpq4tvcD2vjQSg0DZIMOFKseVO85TmoxDhz0p80slIzS2c2Juq8VJE0WWHS8NnCa751MexUg2OMmrbCaas9otst9hC03B4NhZHs1VRgo5qet2vtMTbVG0hcEFM+IsOIWtOAD5YNaWtFMz9iXqi/MJW20UpVhv9EirFp6K5PmxVR0YZZSe9c/tH099RmmbYxOS2laiWyM4SeorSbdEZhxUMsNpbQkdAK1Y8GVKVhIcBLLhUeT5VIIG3AFESqu7j60Ypi6cV0mkULOetHKhUpgh80KTK/fQozqPlZaXrU3Zn25bBXLC8DI6CmtqlPwW5W1obH21IBWnqD6VFNu5CiVHJ5+NWCzTUTXbLEu7r0iE093BYaACw2o/on1yarVyaUujS9GeHR1tQRyG/L41LEnFMbJCetdv+rX0vJMdxSW0ujCwjPhz78U7USKFiH2HSo4rjxKmyPOipPFHB9eaTLs5cFRkwn7jcw0vIaQoFXvqQvcNapDCY6B3aEYUg9CPSpxDKCskAA1ya22GVvrJ8CSTQeo2Myj6idTB01Ym49uMdyPOcfdeBGDlXhHurZ1OCRDakJ6OICh94rIkaxg3tkWVVmUpG45Xng/hWqWgD6pjtgYCEAAelVtuP28mjqzthmSc4pWQ1lrNdQ2Uqp4pCTHOayaNFMrM+6KhMrPebdo656VSmtT2hU1aZM3as5JUoEjPxqZvkF+5XB2KjhJNUefoC6plkI292VdT5Vc1owf5HMt0PUunu8CXbi2hOfa5qZlah0MiKV/W6XljoE5zVV012ZwJFwQi5z1IZCcrIOB8KuETs20Wglxve+ArACnBVtxxL9g8iEHWmgGYe9151bn9lKCSfxqpyu1BpmU8i32kOtEkNl04IHlxWhL0vouNKDP1e0SlPtZyKKqJpODGUtqAhboPASmuXxo6mYrP1jqB55ToX3KFHISEcClbbrm7sPgvBDoPGCMVpV4TEuSQGLS2lKeMqSM1BtaUhOSe++ihKvTyqXkx10RTLJpq+onx0KcSUKUAeatbJBbBBzVHcgKhoSpHhA4wKuNoc7y3IJJzis3JVnB3DnigACa6oZVRscUMXyAziuE4rH+2NQbmNPxHO7d3YUtBwcVrU9fdtEisNnXWLO1hKi3EqVFDoAPmD8q1tSLfKMvbao9BfkadoE12bL03qOcXk+FUV505P+HNetQptSTtUD8DXirQkG2ae1Tabnb5bMNiZtZbDqSptTmcDcfLNexrWlxuG2h5tCF7QTsOUn4VpIwYZLk0PjjHFcJrvlRSRU2PDA0brSQVzSmak5neKFcoVNsg+R8VsuZJ6AUsctMpUCpKycoWOMUi28WkqSn9IYpzIlOm1txVgbEklJxzQmi2bXZXX5FnhyH3lPOraSVOKOSo465pyonNR+k3g9pO3kpwQyE/HFP1ClyEvsUb5FHpJBxxSiTmky7IDo4NB6MmcwuItwtpeSUFQ6jPnQT1prd5ioMT6QgZO4J/GhslEdatCsadnqdTNVJCh4SU4q7WqRtAbUOKq0O5zJMoNyCgpPKSOtTDKykg0nNH3XJbwZPV2WpISpORzR1KHd7cVH26RvRtJp2rnzrJyQ9Wa8JeytEZaYX9OfeUnOVcE1IvQEuKyQKcRkJQnge+juL21CdDUR79siOo2rbwPcaQbtcVgfZt4HxqS7zJ9kc+ldU0s/on8KP5GHFJjFUePnIQM0mqI2fYaTn4U9U2sHp/KubVJTnFd8jJpDFNtUTzgD0rrsZlhPAGT7qcuOqFN3Mr5NC5MAYyGkvApIGKcQiGGQ2OlAIO6gtJA4oG7AaHTKt6qcAcU2hJIwT506WQhClHoBRRVuhc3SIi675DzcNrJU4rBx5DzNYh2sWRmxaxWzFK+7dSHAT6nrit+sbJC3Jzmd7hOzPkmsv8Ayg4qHW4k9CfG2rYoj0Nei1cDjCzzO3uKWT0LP2WSRN02IUpIeMdKXm9w5SQeor01oLtQtr1vaj34iM42gIDx9kgeteUexGSJFnceUcqbT3SvhWhW4NyFLjPIC2XAUqB9DVlIynL0nZ60gzIc9hL8CU1IaUMpUhQINLLbUlOSK8b6PuF60hfHtPvzn/oEhRXAkpWRt/5DWs2TXmpYSQlySmW2D0cHP41Sz5/jZo4vvVm0JUQrpxS6elZ/au0mG4kfWUNTCvNSORVvtN8tVzaCok1lRIyElWD+Fdj24MZLG0SX30KGPQ5oU754AejPkc2gqXj05pSTktgDyoJWO/UcYyelB4nBpifJcZt2mGizpi3IUnH2CTz8Keq5pvYZKZembU+MDMVIOPUcU5IoWLZxNHBxRQMUcDmq7ZwfyzTebHRLjqYcJCT5ilzwnFcoThrBtyY6wsOqX7lVJA486RScUdKs1xKdEhAfKF8GppLmUg5zVaQsg5FSsN5a0EIBUUjJAGapbOO+UaOrmrhk5HUCBzS4aC+DUGxLwrINSsaaCByKoUaUZWSMWIjzxTv6O2B5VHCelIwCKH1hn9KoHJjl9lA9Kj5QAHFKrl7vOmct7IrjrGjvJ++uEAJrm6goZFA2BIRT7eKOUlR4oqR4qWQKhAizCcCk5IU86mMj9I5V8KMV7R1+FOIKMBbqx4ldCfSr2lieSZneR2Vixf8AYZZS0jangAYrMO2AB+wuoJ8WQR+NaZIClHArGO2eWpo/REr8ROSMeVep9Uo0eJxyc8tj/slCLKF25x1LrktKXEKQcge6tWtjKkKKvfXnXTd4djLtyof2kpLiU7ByetekIy1JYQdo3qAz8aS5KKG7MW3wcvDSJTIaUkFSTlJ8wanLYh7uWwtJBxzTe1wC66HXs4B6VaG+7WEgAAAdcVg+RzRfCNPx2OSj9whHib0K7xI244o8e3rYHeIUpBHKcGn7e3wp8s+VOIjrEl2Q2hxKlMEBaR1Sax1laNZxQrAvGomoyW0THilPAyc0Kex2lKaBQkY+FCmfyZEeiPnTNYZYuDzMd8PtIWQhwD2h60m4MoxXYqN7wTmjyWyhZSD0r1tiWjYNAkK0Rb1+gUn8CamPOqp2YOyhpxcd1J7hDm5tXx61aknNDJi2GNdFcFdqq2CGNDFDIo8VmTLeSzFYcdWo4ASmgckiUgh4riSVLDbaVLWeiUjJNXKy6CfeWl29yxDawD3KBlZ+VaBpjTtpgrDtugAAcd6sblE/E0jLsKK4GRhZmdl0XqS5lOyL3CVfpOnFaHpnRsfSh+mTZaZct1spCAMoSD1qyvxXHGpTcsqajbfAps4WVUyQylaW0ArIQMAqOTWfLZcnQ1QozTW9sVb5QmMt7Y7p5AGAk1CxZSFAbFg/Ctf1FDblW1Ta2dyByQRWT3vTSmll62OFCh1bJ4NWMeH5FwNjtfHwzhcWrqc0A8oVEfTJcZRalslCh/OlUTQo8YoZ68o/ouY9pTJhuQsUYrKupqJEvnqB91cXP2dSDS3jkh3zIldw9aG9OOtRInIVyVAUQ3Jv2W0uOq9EDNdHDKTAlsRXZMBac5zRi6McGmUCFc5mFLR3DfqrrU01DZjgFR3qHUmrmLx0pdmfseVx40JRWFPELdBCQcgVIY4wOlJIXvOB0o7i+7Qcda3NfVjijweS3vITzyEZS0sNKcJGQCQCazSzzLHdL7dWLultyXkp2LOUFPuq1axnKiWeRJJxtQcfGvPVvflydQtuslSnXXgOPPJp2WSjEHTxuTs3HTWlrDEnKl2+EhJzlBzuxWlWa3FSA49n3VFaPsojQWgsZUEgq+NW3vh3YbSkDA615va3O0mbmPXb7DpCUgIRUjbYa33kIHQnmmNvaK3N2CeauNtFpgRPpLspJcxkpzyKxZzcnZpwgorgiL6lqPLjR43tAeKpFCUIaJ7lCHFgblAYKsetNIMxD0x6StsbVHCCRzTx1srfCSeM9KW2GkPoPEcDB60KhNQXPWMC4fR7HpAXKF3aSmR3mNxI5oUPsdR8/kI2HIoODccmlUozXHEe+vZqXIlovfZVLcXBlwlcobUFJ92auY4NUXspwHZw9Qmr2R51MmIcTvvrrCHZEhLLKCpSj5UpGYU8sJA4NaDpTTzqW2n0NAZ/SI6VUnkohREbDoP7JEmY6FrOCG/LHvq/W21wITKDHiNNKA6pTjmlJLRtTDXfJ7xS+Bt86kbda3J6kuyV9yhPKUHjJ99Z+TO0xscdhbRZnJstx91pS+R5eVWC4RTBaitx7a662te1Zb47v3ml4hkxwpjuXAW2i4lxs8Kx+j8ajpLsiZJhXl2XLgr7tSDCPRXvVVHLlch8MZG3FJefWhBJSlWKeWyCgoJVinEWGlQ3EdTk12ZHLMVa2llJA499BDslox38qa8agsWnIBschyLFce2ynW/aHp91Qmiru1fNLxprTinCgBC1K6lQ61J/lJzbu52etKjRBIZMju5IzylPl/OovsVsztv7LGlS2y285IKtqvIHpXotSUYwRnbUXVodXGPGko2vtBR9TUE/Y2dxLLq0D0q4SYgWCRUVJiupJwOPhWqsSmrMdbs8cqK4bE4r/e1Y+FKt6aSsgrluEVJKS8jpRUuPA0L1IhPymR/s5F0/b2vbCnPeTUmyzEiglllCfgKZIU4fM0ultS8ZNMhrxX6KuTfyS/Yu5LPO2io3ucnpQbZQnqc0qCkHCabSXRSlmcu2HG1oYHWknNygVK6UZaR7Sjge+kgHLgFNR0nuwMKV0oJ5YwXJ2LE5y4RmHazcZM9kWy2NqcGT3hFVrsV0zPu2rGGXYbiGYzneuuKGMAeVXTUz1usE56HLdSh1Z+zChyasPYqxcXZM2eDtgPYS2SMbveKzN3aSgz0mlr0aWlttsd2z5UIzEmVIDTDSlnPiIFG2L3hphO5R86semob0cqWmQG1nqcZryk5ezs2UqJW2sx4UVB7oZA8WRUVqC3NOS0PpSUoX1GeDU6G+9O1Tm4/Ci3NtIZbaV/OlBRIhKJKXITENhhbKjh5S14KR7hUhcghDUwlt11CGjgNDxK+FKNRmmCFJyVY60+trMgr3tAbiaCUhqHemLyzbNPQY9wdbgulreGXV+IJJOM0KReh6XvrqpUxtiVIaPcOL3dCny/nQpbYPqj5xIoqxzQoV7ZdiC39ln+1zP8Aq/AeKhQrpC2XTQ8OO6r7RsK+NarZ2m2Ym1CRgHihQrOy9kD1ppEqbufG/aPCD0FTriUIhuL2JJQnjPxoUKz8o/H2O5rCI4bLRUne2lRGeM1EO/aS8rOTihQqp+x6H/sxFkcECm89IeshWv2gMgihQp8O0KfZgv5Qs+SxpiDHbXhtyRuWPUjpU12cLVO7MW3JByvClZHqOlChWn1FFPP0DeobPf1ozp3JJIFChXo9X8EeW2vzYycbQc5SKbqabyfCKFCrTKaCFKR0ArmSMYoUKAhhFEnzpVgcEnyFChUPohDRxapEzuHCdnHAq1xY7UWKEMp2pA6UKFYey37G/pJepi+qG27rrG4tzm0upb4SCOnNazpdCIWl4LEZCW2w3wAKFCsrcbo2cK5LdZW0iGXv0yetSNqdX9PSngg9aFCstFplteKI7AW202FEdcVXp7zkh4lxWcdMUKFQxmMdNklhBJ5xRI6XVa9s4+kvpaDKyWkqwhRx1I86FCkvsYSka1QbEhUS3shDTi1PK3ckrUTk0KFClAH//2Q=="


def icone_onglet():
    import base64, io
    from PIL import Image
    return Image.open(io.BytesIO(base64.b64decode(LOGO_PHOTO)))


st.set_page_config(page_title="Observatoire Diplôme & Chômage — Maroc",
                   page_icon=icone_onglet(), layout="wide", initial_sidebar_state="collapsed")


def bulle(taille_photo=170, sens="gauche", texte_ar=SLOGAN_AR, texte_lat=SLOGAN):
    """La photo qui « parle » : une bulle de dialogue avec le slogan écrit en machine à écrire."""
    return f"""<div class="scene {sens}"><div class="bulle">
        <div class="ar"><span class="machine">{texte_ar}</span></div>
        <div class="lat">{texte_lat}</div></div>
        <div class="photo">{logo(taille_photo)}</div></div>"""


def logo(taille=56):
    bord = max(2, taille // 40)
    return (f'<img src="data:image/jpeg;base64,{LOGO_PHOTO}" alt="logo" style="width:{taille}px;'
            f'height:{taille}px;border-radius:50%;object-fit:cover;border:{bord + 2}px solid #ffffff;'
            f'box-shadow:0 1px 3px rgba(0,0,0,.08),0 {taille // 8}px {taille // 4}px -{taille // 10}px rgba(0,0,0,.28);flex:none">')

# ---------- Style général ----------
st.markdown(f"""
<style>
@import url('https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700;800&display=swap');
@import url('https://fonts.googleapis.com/css2?family=Cairo:wght@700;800&display=swap');
@import url('https://fonts.googleapis.com/css2?family=Material+Symbols+Rounded:opsz,wght,FILL,GRAD@20..48,400..600,0..1,0');
:root {{ --fond: #ffffff; --tuile: #f5f5f7; --trait: #e8e8ed; --encre: {ENCRE}; --douce: {ENCRE_DOUCE};
        --accent: {ORANGE}; --rayon: 24px; }}
.ic {{ font-family: 'Material Symbols Rounded'; font-weight: normal; font-style: normal; line-height: 1;
       display: inline-block; vertical-align: middle; font-size: 1.15em; letter-spacing: normal;
       text-transform: none; white-space: nowrap; direction: ltr; -webkit-font-smoothing: antialiased; }}
html, body, [class*="css"], .stMarkdown {{ font-family: 'Inter', -apple-system, sans-serif;
       -webkit-font-smoothing: antialiased; }}
.stApp {{ background: var(--fond); }}
.block-container {{ padding-top: 3.4rem; padding-bottom: 4rem; max-width: 1240px; }}
#MainMenu, footer {{ visibility: hidden; }}
header[data-testid="stHeader"] {{ background: rgba(255,255,255,.72); backdrop-filter: saturate(180%) blur(20px); }}
.point {{ display:inline-block; width:.6rem; height:.6rem; border-radius:50%; margin-right:.4rem; }}
.sparkline {{ margin-top: .8rem; }}

/* ---------- Barre latérale ---------- */
section[data-testid="stSidebar"] {{ background: #fbfbfd; border-right: 1px solid var(--trait); }}
section[data-testid="stSidebar"] * {{ color: var(--encre); }}
section[data-testid="stSidebar"] .stRadio label {{ padding: .45rem .7rem; border-radius: 12px; width: 100%;
    font-weight: 500; transition: background .15s; }}
section[data-testid="stSidebar"] .stRadio label:hover {{ background: #ececf0; }}
section[data-testid="stSidebar"] .stRadio label:has(input:checked) {{ background: #ffffff; font-weight: 700;
    box-shadow: 0 1px 2px rgba(0,0,0,.06), 0 4px 14px -6px rgba(0,0,0,.12); }}
section[data-testid="stSidebar"] .stRadio label > div:first-child {{ display: none; }}
section[data-testid="stSidebar"] hr {{ border-color: var(--trait); }}

/* ---------- Hero ---------- */
.hero {{ background: var(--fond); padding: 1.5rem 0 2.6rem; margin-bottom: 1.4rem; color: var(--encre);
         border-bottom: 1px solid var(--trait); }}
.hero .sur-titre {{ font-size: .95rem; font-weight: 600; color: var(--accent); letter-spacing: 0; }}
.hero h1 {{ color: var(--encre); font-size: 3.6rem; line-height: 1.04; font-weight: 800; letter-spacing: -.035em;
            margin: .5rem 0 1rem; padding: 0; }}
.hero h1 em {{ font-style: normal; color: var(--accent); }}
.hero p {{ font-size: 1.22rem; line-height: 1.55; color: var(--douce); max-width: 640px; margin: 0; }}
.hero p b {{ color: var(--encre); }}
.puces {{ margin-top: 1.6rem; display: flex; flex-wrap: wrap; gap: .5rem; }}
.puce {{ background: var(--tuile); color: var(--encre); padding: .42rem .95rem; border-radius: 999px;
         font-size: .84rem; font-weight: 500; }}
.puce .ic {{ font-size: 1.05rem; margin-right: .3rem; color: var(--douce); }}
.logo-hero {{ flex: none; }}
@media (max-width: 900px) {{ .logo-hero {{ display: none; }} .hero h1 {{ font-size: 2.6rem; }} }}

/* ---------- La photo qui parle (bulle façon messagerie) ---------- */
.scene {{ display: flex; flex-direction: column; align-items: flex-end; gap: .35rem; flex: none; }}
.scene .photo {{ margin-right: 1.4rem; animation: respire 3.6s ease-in-out infinite; }}
@keyframes respire {{ 0%,100% {{ transform: translateY(0); }} 50% {{ transform: translateY(-4px); }} }}
.bulle {{ position: relative; background: var(--tuile); color: var(--encre); border-radius: 26px;
          padding: .95rem 1.35rem; max-width: 470px; margin-bottom: .9rem; text-align: right;
          animation: monter .5s cubic-bezier(.2,.8,.2,1) both; }}
.bulle::after {{ content: ""; position: absolute; bottom: -9px; right: 64px; width: 22px; height: 22px;
                 background: var(--tuile); border-radius: 0 0 0 18px; transform: skewX(-25deg); }}
@keyframes monter {{ from {{ opacity: 0; transform: translateY(10px) scale(.96); }} to {{ opacity: 1; transform: none; }} }}
.bulle .ar {{ font-family: 'Cairo', sans-serif; font-weight: 800; font-size: 1.6rem; color: var(--encre);
              direction: rtl; line-height: 1.45; }}
.machine {{ display: inline-block; white-space: nowrap; clip-path: inset(0 0 0 100%);
            animation: ecrire 2.6s steps(28, end) .5s forwards; }}
@keyframes ecrire {{ to {{ clip-path: inset(0 0 0 0); }} }}
.bulle .lat {{ font-weight: 600; color: var(--accent); font-size: 1rem; opacity: 0;
               animation: apparaitre .6s 3.1s forwards; }}
@keyframes apparaitre {{ to {{ opacity: 1; }} }}
.scene.petite .bulle {{ max-width: 250px; padding: .65rem 1rem; background: #ffffff; }}
.scene.petite .bulle::after {{ right: 38px; background: #ffffff; }}
.scene.petite .bulle .ar {{ font-size: 1.15rem; }}
.reaction {{ display: flex; align-items: center; gap: 1.4rem; margin-top: 1.1rem; padding: 1.2rem 1.4rem;
  background: var(--tuile); border-radius: var(--rayon); }}
.reaction .scene .photo {{ margin-right: .6rem; }}
.reaction-texte {{ color: var(--douce); font-size: 1rem; line-height: 1.5; }}
.reaction-texte b {{ color: var(--encre); }}

/* ---------- Titres ---------- */
.titre-page {{ font-size: 3rem !important; font-weight: 800; line-height: 1.06; letter-spacing: -.035em;
               color: var(--encre); margin: 0; }}
.sous-titre {{ color: var(--douce); font-size: 1.2rem; line-height: 1.5; margin: .6rem 0 2.2rem; max-width: 760px; }}
.section {{ font-size: 1.55rem; font-weight: 700; letter-spacing: -.02em; color: var(--encre);
            margin: 2.8rem 0 1rem; display: flex; align-items: center; gap: .55rem; }}
.section .ic {{ color: var(--accent); font-size: 1.5rem; }}

/* ---------- Tuiles ---------- */
.carte {{ background: var(--tuile); border-radius: var(--rayon); padding: 1.6rem 1.6rem 1.4rem; height: 100%;
          transition: transform .25s cubic-bezier(.2,.8,.2,1), box-shadow .25s; }}
.carte:hover, .constat:hover, .etape:hover {{ transform: translateY(-3px) scale(1.01);
          box-shadow: 0 18px 40px -22px rgba(0,0,0,.25); }}
.kpi-label {{ color: var(--douce); font-size: .9rem; font-weight: 600; }}
.kpi-valeur {{ font-size: 3rem; font-weight: 700; letter-spacing: -.035em; color: var(--encre); line-height: 1;
               margin: .55rem 0 .7rem; font-variant-numeric: tabular-nums; }}
.pastille {{ display: inline-flex; align-items: center; gap: .2rem; padding: .22rem .65rem; border-radius: 999px;
             font-size: .8rem; font-weight: 600; background: #ffffff; }}
.hausse {{ color: #c4320a; }}
.baisse {{ color: #0f7b55; }}
.neutre {{ color: #1b4f8a; }}
.kpi-note {{ color: var(--douce); font-size: .85rem; margin-top: .5rem; min-height: 2.2em; line-height: 1.4; }}
div[data-testid="stHorizontalBlock"] {{ gap: 1.1rem; align-items: stretch; }}
div[data-testid="stColumn"] > div {{ height: 100%; }}
div[data-testid="stVegaLiteChart"], div[data-testid="stArrowVegaLiteChart"] {{ background: #ffffff;
    border-radius: var(--rayon); padding: 0; border: 1px solid var(--trait); overflow: hidden; }}
div[data-testid="stDataFrame"] {{ border-radius: 18px; overflow: hidden; border: 1px solid var(--trait); }}
div[data-testid="stAlert"] {{ border-radius: 18px; border: none; }}
.stButton button, .stDownloadButton button {{ border-radius: 999px; font-weight: 600; padding: .45rem 1.2rem; }}
.stButton button[kind="primary"] {{ background: var(--encre); border-color: var(--encre); }}

.constat {{ background: var(--tuile); border-radius: var(--rayon); padding: 1.6rem; min-height: 180px; height: 100%;
            transition: transform .25s cubic-bezier(.2,.8,.2,1), box-shadow .25s; }}
.constat .chiffre {{ font-size: 2.6rem; font-weight: 800; letter-spacing: -.035em; color: var(--c); line-height: 1.05; }}
.constat .texte {{ color: var(--douce); font-size: 1rem; line-height: 1.5; margin-top: .6rem; }}

.alerte {{ background: var(--tuile); border-radius: 20px; padding: 1.1rem 1.3rem; margin-bottom: .7rem;
           display: flex; justify-content: space-between; align-items: center; position: relative; }}
.alerte::before {{ content: ""; width: 10px; height: 10px; border-radius: 50%; background: var(--c);
                   margin-right: 1rem; flex: none; box-shadow: 0 0 0 5px color-mix(in srgb, var(--c) 18%, transparent); }}
.alerte > div:first-child {{ flex: 1; }}
.alerte .groupe {{ font-weight: 700; color: var(--encre); }}
.alerte .detail {{ color: var(--douce); font-size: .88rem; }}
.alerte .valeur {{ font-size: 1.6rem; font-weight: 700; letter-spacing: -.02em; color: var(--encre); text-align: right; }}

.etape {{ background: var(--tuile); border-radius: var(--rayon); padding: 1.4rem 1.1rem; text-align: center;
          height: 100%; min-height: 180px; transition: transform .25s, box-shadow .25s; }}
.etape .ic {{ font-size: 2rem; color: var(--accent); background: #ffffff; border-radius: 16px; padding: .6rem; }}
.etape .nom {{ font-weight: 700; color: var(--encre); margin-top: .7rem; }}
.etape .desc {{ color: var(--douce); font-size: .85rem; margin-top: .3rem; line-height: 1.4; }}
.fleche {{ text-align: center; font-size: 1.6rem; color: #c7c7cc; padding-top: 3.8rem; }}

.console {{ background: #1d1d1f; border-radius: var(--rayon); padding: 1.6rem 1.7rem; color: #f5f5f7; height: 100%; }}
.console .titre {{ font-size: .85rem; color: #a1a1a6; font-weight: 600; }}
.console .grand {{ font-size: 2.6rem; font-weight: 700; letter-spacing: -.03em; color: #ffffff; line-height: 1.1;
                   margin-top: .3rem; font-variant-numeric: tabular-nums; }}
.console .petit {{ color: #a1a1a6; font-size: .85rem; margin-top: .2rem; }}
.voyant {{ display: flex; align-items: center; gap: .7rem; padding: .6rem 0;
           border-bottom: 1px solid #2c2c2e; font-size: .92rem; }}
.voyant:last-child {{ border-bottom: none; }}
.voyant .led {{ width: .6rem; height: .6rem; border-radius: 50%; flex: none; }}
.led.ok {{ background: #30d158; box-shadow: 0 0 0 4px rgba(48,209,88,.18); }}
.led.attention {{ background: #ff9f0a; box-shadow: 0 0 0 4px rgba(255,159,10,.18); }}
.voyant .val {{ margin-left: auto; color: #ffffff; font-weight: 600; font-variant-numeric: tabular-nums; }}
.journal {{ font-family: 'SF Mono', 'JetBrains Mono', ui-monospace, monospace; font-size: .8rem; line-height: 1.7;
            color: #30d158; white-space: pre; overflow-x: auto; }}
.journal .t {{ color: #8e8e93; }}

.pictos {{ display: grid; grid-template-columns: repeat(20, 1fr); gap: 3px; margin-top: .9rem; }}
.pictos .ic {{ font-size: 1.35rem; font-variation-settings: 'FILL' 1; }}
.verdict {{ font-size: 1.2rem; color: var(--encre); line-height: 1.55; }}
.verdict b {{ color: var(--accent); }}
.presentation section[data-testid="stSidebar"] {{ display: none; }}

/* ---------- Navigation en haut ---------- */
section[data-testid="stSidebar"], [data-testid="stSidebarCollapsedControl"], [data-testid="collapsedControl"] {{ display: none; }}
.st-key-barre {{ border-bottom: 1px solid var(--trait); padding-bottom: .9rem; margin-bottom: 1.6rem; }}
.marque {{ display: flex; align-items: center; gap: .55rem; font-size: 1.05rem; color: var(--encre); white-space: nowrap; }}
.marque b {{ font-weight: 800; letter-spacing: -.02em; }}
.marque-point {{ width: 12px; height: 12px; border-radius: 4px; background: var(--accent); transform: rotate(45deg); }}
.marque-sous {{ color: var(--douce); font-size: .88rem; font-weight: 500; margin-left: .2rem; }}
.st-key-barre [data-testid="stButtonGroup"] {{ justify-content: center; }}
.st-key-barre [data-testid="stToggle"], .st-key-barre .stCheckbox {{ display: flex; justify-content: flex-end; }}
.st-key-barre [data-testid="stButtonGroup"] button {{ border-radius: 999px !important; font-weight: 600; }}

.risque {{ padding: 2rem 2.1rem; }}
.risque .sur-titre {{ font-size: .95rem; font-weight: 600; color: var(--douce); }}
.risque h1 {{ color: var(--accent); font-weight: 800; letter-spacing: -.045em; line-height: 1; padding: 0; }}
.risque p {{ color: var(--douce); font-size: 1.05rem; line-height: 1.55; margin: 0; }}
.risque p b {{ color: var(--encre); }}
.reaction-cri {{ flex: none; text-align: center; padding-right: 1.4rem; border-right: 1px solid var(--trait); }}
.reaction-cri .ar {{ font-family: 'Cairo', sans-serif; font-weight: 800; font-size: 1.7rem; color: var(--accent);
                     direction: rtl; line-height: 1.3; }}
.reaction-cri .lat {{ font-weight: 600; color: var(--encre); font-size: .95rem; }}

.pied {{ margin-top: 4rem; padding-top: 1.4rem; border-top: 1px solid var(--trait); color: var(--douce);
         font-size: .8rem; text-align: center; }}
</style>
""", unsafe_allow_html=True)


# ============================================================
# 1. Moteur de calcul : Spark, sinon SQLite
# ============================================================
@st.cache_resource(show_spinner="Démarrage de Spark…")
def demarrer_moteur():
    tables = {os.path.basename(f)[:-4]: f for f in glob.glob(f"{DOSSIER}/*.csv")}
    try:
        from pyspark.sql import SparkSession
        spark = (SparkSession.builder.master("local[1]").appName("observatoire-chomage")
                 .config("spark.driver.memory", "512m")
                 .config("spark.ui.enabled", "false")
                 .config("spark.sql.shuffle.partitions", "2")
                 .getOrCreate())
        spark.sparkContext.setLogLevel("ERROR")
        for nom, chemin in tables.items():
            spark.read.csv(chemin, header=True, inferSchema=True).createOrReplaceTempView(nom)
        return "Spark", spark
    except Exception as erreur:
        print("Spark indisponible :", erreur)
        connexion = sqlite3.connect(":memory:", check_same_thread=False)
        for nom, chemin in tables.items():
            pd.read_csv(chemin).to_sql(nom, connexion, index=False)
        return "SQLite (secours)", connexion


MOTEUR, CONNEXION = demarrer_moteur()


@st.cache_data(show_spinner=False)
def sql(requete):
    if MOTEUR == "Spark":
        return CONNEXION.sql(requete).toPandas()
    return pd.read_sql_query(requete, CONNEXION)


# ============================================================
# 2. Petits composants visuels
# ============================================================
def ic(nom):
    return f'<span class="ic">{nom}</span>'


def entete(titre, sous_titre):
    st.markdown(f'<div class="titre-page">{titre}</div><div class="sous-titre">{sous_titre}</div>',
                unsafe_allow_html=True)


def section(titre):
    st.markdown(f'<div class="section">{titre}</div>', unsafe_allow_html=True)


def sparkline(valeurs, couleur=BLEU, largeur=240, hauteur=46):
    valeurs = [v for v in valeurs if pd.notna(v)]
    if len(valeurs) < 2:
        return ""
    bas, haut = min(valeurs), max(valeurs)
    etendue = (haut - bas) or 1
    pas = largeur / (len(valeurs) - 1)
    points = [(i * pas, hauteur - 4 - (v - bas) / etendue * (hauteur - 8)) for i, v in enumerate(valeurs)]
    trace = " ".join(f"{x:.1f},{y:.1f}" for x, y in points)
    aire = f"0,{hauteur} " + trace + f" {largeur},{hauteur}"
    x, y = points[-1]
    return f"""<svg class="sparkline" viewBox="0 0 {largeur} {hauteur}" width="100%" height="{hauteur}"
        preserveAspectRatio="none"><polygon points="{aire}" fill="{couleur}" fill-opacity=".10"/>
        <polyline points="{trace}" fill="none" stroke="{couleur}" stroke-width="2"
        vector-effect="non-scaling-stroke"/><circle cx="{x:.1f}" cy="{y:.1f}" r="3" fill="{couleur}"/></svg>"""


def fleche(variation):
    return ic("trending_up") if variation > 0 else ic("trending_down")


def kpi(colonne, label, valeur, variation, note, serie=None, couleur=BLEU):
    sens = "hausse" if variation > 0 else "baisse"
    html = f"""<div class="carte"><div class="kpi-label">{label}</div>
        <div class="kpi-valeur">{valeur:.1f} %</div>
        <span class="pastille {sens}">{fleche(variation)} {variation:+.1f} pt sur un an</span>
        {sparkline(serie, couleur) if serie is not None else ""}
        <div class="kpi-note">{note}</div></div>"""
    colonne.markdown(" ".join(html.split()), unsafe_allow_html=True)


def constat(colonne, couleur, chiffre, texte):
    colonne.markdown(f"""<div class="constat" style="--c:{couleur}">
        <div class="chiffre">{chiffre}</div><div class="texte">{texte}</div></div>""",
                     unsafe_allow_html=True)


def nom_groupe(ligne):
    morceaux = []
    if ligne["diplome"] != "Ensemble": morceaux.append(ligne["diplome"])
    if ligne["age"] != "Ensemble": morceaux.append(ligne["age"].replace(" - ", "-") + " ans")
    if ligne["sexe"] == "Féminin": morceaux.append("femmes")
    if ligne["sexe"] == "Masculin": morceaux.append("hommes")
    if ligne["milieu"] != "Ensemble": morceaux.append("milieu " + ligne["milieu"].lower())
    texte = ", ".join(morceaux) or "Ensemble du pays"
    return texte[0].upper() + texte[1:]


def style_graphique(graphique, hauteur=360):
    return (graphique.properties(height=hauteur)
            .configure(background="#ffffff", padding={"left": 14, "right": 48, "top": 14, "bottom": 10},
                       autosize=alt.AutoSizeParams(type="fit", contains="padding"))
            .configure_view(strokeWidth=0)
            .configure_axis(labelColor=ENCRE_DOUCE, titleColor=ENCRE_DOUCE, gridColor="#f0f0f2",
                            domainColor="#d2d2d7", labelFont="Inter", titleFont="Inter", labelFontSize=12)
            .configure_legend(labelColor=ENCRE, titleColor=ENCRE_DOUCE, orient="top",
                              labelFont="Inter", titleFont="Inter", labelFontSize=12, symbolStrokeWidth=3,
                              columnPadding=22, symbolType="circle", symbolSize=110))


def bande_covid(temporel):
    if temporel:
        zone = pd.DataFrame({"debut": [pd.Timestamp("2020-01-01")], "fin": [pd.Timestamp("2021-12-31")],
                             "texte": ["Covid-19"]})
        type_x = "T"
    else:
        zone = pd.DataFrame({"debut": [2019.6], "fin": [2021.4], "texte": ["Covid-19"]})
        type_x = "Q"
    rect = alt.Chart(zone).mark_rect(color="#9c9c9c", opacity=.12).encode(
        x=alt.X(f"debut:{type_x}"), x2="fin")
    texte = alt.Chart(zone).mark_text(align="left", baseline="top", dx=4, dy=4, color=ENCRE_DOUCE,
                                      fontSize=11, fontWeight="bold").encode(
        x=alt.X(f"debut:{type_x}"), y=alt.value(0), text="texte:N")
    return rect + texte


def courbes(donnees, x, y, couleur, domaine, palette, titre_y="Taux de chômage (%)", temporel=False, covid=True):
    type_x = "T" if temporel else "Q"
    axe = (alt.Axis(format="%Y", labelAngle=0) if temporel
           else alt.Axis(format="d", labelAngle=0, tickMinStep=1, labelOverlap=True))
    survol = alt.selection_point(fields=[x], nearest=True, on="pointerover", empty=False)
    base = alt.Chart(donnees).encode(
        x=alt.X(f"{x}:{type_x}", title=None, axis=axe, scale=alt.Scale(zero=False, nice=False)),
        y=alt.Y(f"{y}:Q", title=titre_y),
        color=alt.Color(f"{couleur}:N", title=None, scale=alt.Scale(domain=domaine, range=palette)))
    lignes = base.mark_line(strokeWidth=2.5, interpolate="monotone")
    points = base.mark_circle(size=80).encode(
        opacity=alt.condition(survol, alt.value(1), alt.value(0)),
        tooltip=[alt.Tooltip(f"{couleur}:N", title="Groupe"),
                 alt.Tooltip(f"{x}:{type_x}", title="Période", format="%Y-%m" if temporel else ""),
                 alt.Tooltip(f"{y}:Q", title="Taux (%)", format=".1f")]).add_params(survol)
    regle = alt.Chart(donnees).mark_rule(color="#d2d2d7").encode(
        x=f"{x}:{type_x}").transform_filter(survol)
    graphique = lignes + regle + points
    return (bande_covid(temporel) + graphique) if covid else graphique


def barres_etiquetees(graphique, champ, format_texte=".1f"):
    return graphique + graphique.mark_text(align="left", dx=5, color=ENCRE, fontSize=12,
                                           fontWeight="bold").encode(text=alt.Text(f"{champ}:Q", format=format_texte),
                                                                     color=alt.value(ENCRE))


# ============================================================
# 3. Barre latérale et mode présentation
# ============================================================
PAGES = [":material/home: Accueil", ":material/person_search: Et si c'était vous ?",
         ":material/school: Diplôme", ":material/groups: Âge et sexe", ":material/map: Régions",
         ":material/play_circle: Rejouer le flux", ":material/notifications_active: Prévisions et alertes",
         ":material/calculate: Simulateur MLlib", ":material/monitor_heart: Centre de contrôle",
         ":material/account_tree: Architecture Big Data", ":material/database: Explorateur SQL"]


def aller(decalage):
    position = PAGES.index(st.session_state.nav)
    st.session_state.nav = PAGES[(position + decalage) % len(PAGES)]


def quitter_presentation():
    st.session_state.presentation = False


RUBRIQUES = {"Découvrir": PAGES[0:2], "Analyser": PAGES[2:5], "Prédire": PAGES[5:8], "Coulisses": PAGES[8:11]}


def rubrique_de(nom_page):
    return next(r for r, liste in RUBRIQUES.items() if nom_page in liste)


if "nav" not in st.session_state:
    depart = str(st.query_params.get("page", "0"))
    st.session_state.nav = PAGES[min(int(depart), len(PAGES) - 1)] if depart.isdigit() else PAGES[0]
page = st.session_state.nav

# ---------- Barre de navigation en haut (remplace le menu latéral) ----------
with st.container(key="barre"):
    gauche, milieu, droite = st.columns([1.25, 2.2, .8], vertical_alignment="center")
    gauche.markdown('<div class="marque"><span class="marque-point"></span><b>Observatoire</b>'
                    '<span class="marque-sous">Diplôme &amp; chômage · Maroc</span></div>', unsafe_allow_html=True)
    with milieu:
        rubrique = st.segmented_control("Rubrique", list(RUBRIQUES), default=rubrique_de(page),
                                        key=f"rubrique_{PAGES.index(page)}", label_visibility="collapsed")
    droite.toggle("Présentation", key="presentation", help="Plein écran avec Précédent / Suivant")
    choix = st.pills("Page", RUBRIQUES[rubrique_de(page)], default=page, key=f"onglet_{PAGES.index(page)}",
                     label_visibility="collapsed")
if rubrique and rubrique != rubrique_de(page):
    st.session_state.nav = RUBRIQUES[rubrique][0]
    st.rerun()
if choix and choix != page:
    st.session_state.nav = choix
    st.rerun()


if st.session_state.get("presentation"):
    st.markdown("""<style>.st-key-barre, header[data-testid="stHeader"] {display:none;}
        .block-container {padding-top: 1.2rem; max-width: 1400px;}</style>""", unsafe_allow_html=True)
    barre = st.columns([1, 1, 4, 1])
    barre[0].button("Précédent", icon=":material/arrow_back:", on_click=aller, args=(-1,), width="stretch")
    barre[1].button("Suivant", icon=":material/arrow_forward:", on_click=aller, args=(1,), width="stretch",
                    type="primary")
    barre[2].markdown(f"<div style='padding-top:.45rem;color:{ENCRE_DOUCE};text-align:center'>"
                      f"Diapositive {PAGES.index(page) + 1} / {len(PAGES)} · appuyez sur F11 pour le plein écran</div>",
                      unsafe_allow_html=True)
    barre[3].button("Quitter", icon=":material/close:", on_click=quitter_presentation, width="stretch")

# ============================================================
# 4. Pages
# ============================================================
if page.endswith("Accueil"):
    dernier = sql("""SELECT diplome, age, sexe, milieu, periode, taux, variation_annuelle
                     FROM gold_dernier_trimestre""")

    def chercher(diplome="Ensemble", age="Ensemble", sexe="Ensemble", milieu="Ensemble"):
        return dernier[(dernier.diplome == diplome) & (dernier.age == age)
                       & (dernier.sexe == sexe) & (dernier.milieu == milieu)].iloc[0]

    periode = dernier.periode.iloc[0]
    st.markdown(f"""<div class="hero"><div style="display:flex;align-items:center;gap:2.2rem">
        <div style="flex:1;min-width:0">
        <div class="sur-titre">Observatoire du chômage · données HCP · {periode}</div>
        <h1>Le diplôme <em>protège-t-il</em><br>du chômage au Maroc ?</h1>
        <p>Vingt ans de données de l'Enquête nationale sur l'emploi, traitées en temps réel avec
        Apache Spark, pour comprendre qui est touché, comment cela évolue, et qui surveiller demain.</p>
        <div class="puces"><span class="puce">{ic("bolt")}Spark Structured Streaming</span>
        <span class="puce">{ic("layers")}Bronze · Silver · Gold</span>
        <span class="puce">{ic("psychology")}Spark MLlib</span>
        <span class="puce">{ic("cloud")}Databricks</span>
        <span class="puce">{ic("dataset")}4 320 mesures · 54 groupes · 80 trimestres</span></div>
        </div><div class="logo-hero">{bulle(170)}</div></div></div>""", unsafe_allow_html=True)

    sup_actuel = chercher(diplome="Niveau supérieur").taux
    sur_combien = round(100 / sup_actuel) if sup_actuel else 0
    st.iframe(f"""
    <link href="https://fonts.googleapis.com/css2?family=Inter:wght@500;800&display=swap" rel="stylesheet">
    <div style="font-family:Inter,sans-serif;display:flex;align-items:center;gap:2rem;padding:.6rem 1.4rem;
                border-radius:24px;background:#f5f5f7">
      <div id="n" style="font-size:4.6rem;font-weight:800;letter-spacing:-.04em;color:{ORANGE};min-width:250px;
                         font-variant-numeric:tabular-nums">{sup_actuel:.1f} %</div>
      <div style="font-size:1.6rem;font-weight:700;letter-spacing:-.02em;color:{ENCRE};line-height:1.3">
        Au Maroc, <span style="color:{ORANGE}">un diplômé du supérieur sur {sur_combien}</span><br>
        est au chômage.
        <div style="font-size:.95rem;font-weight:500;color:{ENCRE_DOUCE};margin-top:.3rem">
        Contre {chercher(diplome="Sans diplôme").taux:.1f} % des personnes sans diplôme · HCP, {periode}</div></div>
    </div>
    <script>
      const cible = {sup_actuel:.1f}, duree = 1600, debut = performance.now();
      function etape(t) {{
        const p = Math.max(0, Math.min((t - debut) / duree, 1)), e = 1 - Math.pow(1 - p, 3);
        document.getElementById("n").textContent = (cible * e).toFixed(1).replace(".", ",") + " %";
        if (p < 1) requestAnimationFrame(etape);
      }}
      requestAnimationFrame(etape);
    </script>""", height=150)

    historique = sql("""
        SELECT annee,
          AVG(CASE WHEN source = 'i4248' AND diplome = 'Ensemble' AND sexe = 'Ensemble' THEN taux END) AS national,
          AVG(CASE WHEN source = 'i4248' AND diplome = 'Niveau supérieur' AND sexe = 'Ensemble' THEN taux END) AS superieur,
          AVG(CASE WHEN source = 'i4248' AND diplome = 'Ensemble' AND sexe = 'Féminin' THEN taux END) AS femmes,
          AVG(CASE WHEN source = 'i4252' AND age = '15 - 24' AND sexe = 'Ensemble' THEN taux END) AS jeunes
        FROM silver_chomage GROUP BY annee ORDER BY annee""")
    c1, c2, c3, c4 = st.columns(4)
    for colonne, label, ligne, note, champ, couleur in [
            (c1, "Chômage national", chercher(), "Ensemble de la population active · 2006-2025", "national", GRIS),
            (c2, "Diplômés du supérieur", chercher(diplome="Niveau supérieur"), "Le taux le plus élevé par diplôme",
             "superieur", ORANGE),
            (c3, "Femmes", chercher(sexe="Féminin"), "Près de deux fois le taux des hommes", "femmes", FEMMES),
            (c4, "Jeunes de 15 à 24 ans", chercher(age="15 - 24"), "Plus d'un jeune actif sur trois", "jeunes", BLEU)]:
        kpi(colonne, label, ligne.taux, ligne.variation_annuelle, note, list(historique[champ]), couleur)

    section("La réponse en trois chiffres")
    sup, sans = chercher(diplome="Niveau supérieur"), chercher(diplome="Sans diplôme")
    femmes_sup = sql("""SELECT femmes, hommes FROM gold_ecart_sexe WHERE diplome = 'Niveau supérieur'
                        ORDER BY trimestre DESC LIMIT 1""").iloc[0]
    jeunes_f = chercher(age="15 - 24", sexe="Féminin")
    c1, c2, c3 = st.columns(3)
    constat(c1, ORANGE, f"× {sup.taux / sans.taux:.0f}",
            f"Un diplômé du supérieur a <b>{sup.taux / sans.taux:.0f} fois plus</b> de risque d'être au chômage "
            f"qu'une personne sans diplôme ({sup.taux:.1f} % contre {sans.taux:.1f} %).")
    constat(c2, FEMMES, f"{femmes_sup.femmes:.1f} %",
            f"des <b>femmes diplômées du supérieur</b> sont au chômage, contre {femmes_sup.hommes:.1f} % des hommes.")
    constat(c3, NUIT, f"{jeunes_f.taux:.1f} %",
            f"des <b>jeunes femmes de 15 à 24 ans</b> sont au chômage, le groupe qui se dégrade le plus "
            f"({jeunes_f.variation_annuelle:+.1f} pt en un an).")

    section("Vingt ans d'évolution par diplôme")
    annuel = sql("SELECT annee, diplome, taux_moyen FROM gold_diplome_annuel ORDER BY annee")
    st.altair_chart(style_graphique(courbes(annuel, "annee", "taux_moyen", "diplome",
                                            list(COULEURS_DIPLOME), list(COULEURS_DIPLOME.values())), 340),
                    width="stretch")
    st.caption("Moyenne annuelle des quatre trimestres. Survolez le graphique pour lire les valeurs.")


elif page.endswith("Et si c'était vous ?"):
    entete("Et si c'était vous ?", "Choisissez un profil : l'application calcule son risque de chômage à partir "
                                   "des dernières données du HCP et du modèle MLlib.")
    dernier = sql("""SELECT source, diplome, age, sexe, milieu, periode, taux, variation_annuelle
                     FROM gold_dernier_trimestre""")
    c = st.columns(4)
    sexe = c[0].segmented_control("Sexe", ["Féminin", "Masculin"], default="Féminin",
                                  format_func=lambda v: "Femme" if v == "Féminin" else "Homme") or "Féminin"
    age = c[1].selectbox("Âge", ["15 - 24", "25 - 34", "35 - 44", "45 et plus"], index=1,
                         format_func=lambda v: v.replace(" - ", " à ") + (" ans" if "-" in v else " ans"))
    diplome = c[2].selectbox("Diplôme", ["Niveau supérieur", "Niveau moyen", "Sans diplôme"])
    milieu = c[3].segmented_control("Milieu", ["Urbain", "Rural"], default="Urbain",
                                    format_func=lambda v: "Ville" if v == "Urbain" else "Campagne") or "Urbain"

    def taux_de(source, **filtres):
        ligne = dernier[dernier.source == source]
        for colonne in ["diplome", "age", "sexe", "milieu"]:
            ligne = ligne[ligne[colonne] == filtres.get(colonne, "Ensemble")]
        return ligne.iloc[0] if len(ligne) else None

    principal = taux_de("i4248", diplome=diplome, sexe=sexe)
    fiche = dernier[(dernier.source == "i4248") & (dernier.diplome != "Ensemble") & (dernier.sexe != "Ensemble")]
    moins_touche = fiche.sort_values("taux").iloc[0]
    national = taux_de("i4248")
    rapport = principal.taux / moins_touche.taux if moins_touche.taux else 0
    sur_100 = int(round(principal.taux))

    g, d = st.columns([1.05, 1])
    with g:
        nom_sexe = "une femme" if sexe == "Féminin" else "un homme"
        nom_dip = {"Niveau supérieur": "diplômée du supérieur" if sexe == "Féminin" else "diplômé du supérieur",
                   "Niveau moyen": "de niveau moyen", "Sans diplôme": "sans diplôme"}[diplome]
        st.markdown(f"""<div class="carte risque" style="margin-bottom:1rem">
            <div class="sur-titre">Votre risque de chômage · {principal.periode}</div>
            <h1 style="font-size:4.4rem;margin:.4rem 0">{principal.taux:.1f} %</h1>
            <p>Pour {nom_sexe} {nom_dip}. C'est <b>{rapport:.1f} fois</b> le taux du groupe le moins touché
            ({nom_groupe(moins_touche).lower()} : {moins_touche.taux:.1f} %), et
            {principal.taux - national.taux:+.1f} points par rapport à la moyenne nationale ({national.taux:.1f} %).</p>
            </div>""", unsafe_allow_html=True)
        couleur = FEMMES if sexe == "Féminin" else HOMMES
        pictos = "".join(f'<span class="ic" style="color:{couleur if i < sur_100 else "#d2d2d7"}">person</span>'
                         for i in range(100))
        st.markdown(f"""<div class="carte"><div class="verdict">Sur <b>100 personnes actives</b> qui vous
            ressemblent, environ <b>{sur_100}</b> cherchent un emploi sans en trouver.</div>
            <div class="pictos">{pictos}</div></div>""", unsafe_allow_html=True)
        if principal.taux > 20:
            st.markdown(f"""<div class="reaction"><div class="reaction-cri"><div class="ar">الخدمة فين هي؟</div>
                <div class="lat">Lkhedma fin hiya ?</div></div>
                <div class="reaction-texte"><b>Au-dessus de 20 %</b>, plus d'une personne active sur cinq
                avec ce profil est au chômage.</div></div>""", unsafe_allow_html=True)
    with d:
        section(f"{ic('tune')} Votre profil sous quatre angles")
        angles = [("Diplôme × sexe", taux_de("i4248", diplome=diplome, sexe=sexe)),
                  ("Diplôme × milieu", taux_de("i4247", diplome=diplome, milieu=milieu)),
                  ("Âge × sexe", taux_de("i4252", age=age, sexe=sexe)),
                  ("Âge × milieu", taux_de("i4249", age=age, milieu=milieu))]
        a, b = st.columns(2)
        for i, (titre, ligne) in enumerate(angles):
            if ligne is not None:
                kpi(a if i % 2 == 0 else b, titre, ligne.taux, ligne.variation_annuelle, nom_groupe(ligne))
                (a if i % 2 == 0 else b).markdown("<div style='height:.8rem'></div>", unsafe_allow_html=True)
        prevision = sql(f"""SELECT prevision FROM gold_previsions WHERE diplome = '{diplome}' AND sexe = '{sexe}'
                            AND age = 'Ensemble' AND milieu = 'Ensemble'""")
        risque = sql(f"""SELECT proba_alerte FROM gold_risques WHERE diplome = '{diplome}' AND sexe = '{sexe}'
                         AND age = 'Ensemble' AND milieu = 'Ensemble'""")
        if len(prevision) and len(risque):
            p, r = float(prevision.prevision.iloc[0]), float(risque.proba_alerte.iloc[0])
            st.markdown(f"""<div class="console" style="margin-top:.4rem"><div class="titre">Ce que prévoit Spark MLlib</div>
                <div style="display:flex;gap:2rem;margin-top:.4rem"><div><div class="grand">{p:.1f} %</div>
                <div class="petit">taux prévu au prochain trimestre</div></div>
                <div><div class="grand">{r:.0%}</div><div class="petit">probabilité d'alerte</div></div></div></div>""",
                        unsafe_allow_html=True)
    st.caption("Le HCP publie des croisements deux à deux (diplôme × sexe, âge × milieu…) : le chiffre principal "
               "est celui du croisement diplôme × sexe, les quatre cartes montrent les autres angles.")


elif page.endswith("Centre de contrôle"):
    entete("Centre de contrôle du pipeline", "L'état de chaque couche, des modèles et des données, en un coup d'œil.")
    tables = {os.path.basename(f)[:-4]: len(pd.read_csv(f)) for f in glob.glob(f"{DOSSIER}/*.csv")}
    gold = {t: n for t, n in tables.items() if t.startswith("gold")}
    silver = {t: n for t, n in tables.items() if t.startswith("silver")}
    etat = sql("""SELECT MAX(trimestre) AS dernier, COUNT(*) AS lignes,
                         SUM(CASE WHEN taux IS NULL THEN 1 ELSE 0 END) AS manquants,
                         COUNT(DISTINCT trimestre) AS trimestres FROM silver_chomage""").iloc[0]
    periode = sql("SELECT periode FROM silver_chomage ORDER BY trimestre DESC LIMIT 1").iloc[0, 0]
    modeles = {}
    if os.path.exists(f"{DOSSIER}/modeles.zip"):
        archive = zipfile.ZipFile(f"{DOSSIER}/modeles.zip")
        for nom in archive.namelist():
            if nom.endswith("metadata/part-00000") and nom.count("/") == 2:
                modeles[nom.split("/")[0]] = json.loads(archive.read(nom))
    nb_alertes = tables.get("gold_alertes", 0)

    k = st.columns(4)
    for colonne, titre, grand, petit in [
            (k[0], "Bronze · flux", f"{int(etat.lignes):,}".replace(",", " "), f"lignes ingérées · {int(etat.trimestres)} micro-lots"),
            (k[1], "Silver", f"{sum(silver.values()):,}".replace(",", " "), f"lignes · {len(silver)} tables"),
            (k[2], "Gold", f"{sum(gold.values()):,}".replace(",", " "), f"lignes · {len(gold)} tables"),
            (k[3], "Dernier trimestre", periode, "publié par le HCP et traité")]:
        colonne.markdown(f"""<div class="console"><div class="titre">{titre}</div><div class="grand">{grand}</div>
            <div class="petit">{petit}</div></div>""", unsafe_allow_html=True)

    st.markdown("<div style='height:1rem'></div>", unsafe_allow_html=True)
    g, d = st.columns([1, 1.2])
    controles = [
        ("Moteur de calcul", MOTEUR, MOTEUR == "Spark"),
        ("Fichiers de données", f"{len(tables)} tables", len(tables) >= 11),
        ("Valeurs manquantes (trimestriel)", str(int(etat.manquants)), int(etat.manquants) == 0),
        ("Couverture", f"{int(etat.trimestres)} trimestres", int(etat.trimestres) >= 80),
        ("Modèles MLlib", f"{len(modeles)} chargeables", len(modeles) == 2),
        ("Alertes actives", str(nb_alertes), nb_alertes == 0),
    ]
    for nom, meta in modeles.items():
        date = pd.to_datetime(meta["timestamp"], unit="ms").strftime("%d/%m/%Y %H:%M")
        controles.append((f"Modèle {nom}", f"Spark {meta['sparkVersion']} · {date}", True))
    with g:
        voyants = "".join(f"""<div class="voyant"><span class="led {'ok' if bon else 'attention'}"></span>{nom}
                             <span class="val">{valeur}</span></div>""" for nom, valeur, bon in controles)
        st.markdown(f'<div class="console"><div class="titre">Contrôles automatiques</div>{voyants}</div>',
                    unsafe_allow_html=True)
    with d:
        lots = sql("""SELECT periode, taux FROM silver_chomage
                      WHERE source = 'i4248' AND diplome = 'Ensemble' AND sexe = 'Ensemble'
                      ORDER BY trimestre DESC LIMIT 10""").iloc[::-1]
        lignes = "\n".join(f'<span class="t">[lot {int(etat.trimestres) - len(lots) + i + 1:02d}]</span> '
                           f"{r.periode}  54 lignes  →  bronze  ·  national {r.taux:.1f} %"
                           for i, r in enumerate(lots.itertuples()))
        st.markdown(f"""<div class="console"><div class="titre">Journal du flux (derniers micro-lots)</div>
            <div class="journal">{lignes}\n<span class="t">[fin]</span> flux arrêté · checkpoint enregistré</div></div>""",
                    unsafe_allow_html=True)

    section(f"{ic('speed')} Performance des modèles (test 2023-2025)")
    m = st.columns(4)
    for colonne, titre, valeur, note in [(m[0], "Régression · MAE", "0,92 pt", "référence : 1,07"),
                                         (m[1], "Régression · RMSE", "1,45", "référence : 1,75"),
                                         (m[2], "Classification · rappel", "80 %", "référence : 47 %"),
                                         (m[3], "Classification · AUC", "0,73", "0,5 = hasard")]:
        colonne.markdown(f"""<div class="carte"><div class="kpi-label">{titre}</div>
            <div class="kpi-valeur" style="color:{VERT}">{valeur}</div><div class="kpi-note">{note}</div></div>""",
                         unsafe_allow_html=True)


elif page.endswith("Diplôme"):
    entete("Chômage selon le diplôme",
           "Plus on est diplômé, plus le risque de chômage est élevé : un paradoxe marocain.")
    annuel = sql("SELECT annee, diplome, taux_moyen FROM gold_diplome_annuel ORDER BY annee")
    st.altair_chart(style_graphique(courbes(annuel, "annee", "taux_moyen", "diplome",
                                            list(COULEURS_DIPLOME), list(COULEURS_DIPLOME.values()))),
                    width="stretch")

    section("Femmes / hommes et ville / campagne au dernier trimestre")
    ecarts = sql("""
        SELECT s.diplome, s.femmes, s.hommes, m.urbain, m.rural
        FROM gold_ecart_sexe s
        JOIN gold_ecart_milieu m ON s.trimestre = m.trimestre AND s.diplome = m.diplome
        WHERE s.trimestre = (SELECT MAX(trimestre) FROM gold_ecart_sexe)
        ORDER BY s.femmes""")
    g, d = st.columns(2)
    for colonne, champs, noms, palette in [(g, ["femmes", "hommes"], ["Femmes", "Hommes"], [FEMMES, HOMMES]),
                                           (d, ["urbain", "rural"], ["Urbain", "Rural"], [BLEU, VERT])]:
        long = ecarts.melt(id_vars="diplome", value_vars=champs, var_name="groupe", value_name="taux")
        long["groupe"] = long["groupe"].str.capitalize()
        barres = alt.Chart(long).mark_bar(cornerRadiusEnd=4, height=14).encode(
            y=alt.Y("diplome:N", title=None, sort=list(ecarts.diplome), axis=alt.Axis(labelLimit=220)),
            yOffset=alt.YOffset("groupe:N", sort=noms),
            x=alt.X("taux:Q", title="Taux de chômage (%)"),
            color=alt.Color("groupe:N", title=None, sort=noms, scale=alt.Scale(domain=noms, range=palette)),
            tooltip=["diplome", "groupe", alt.Tooltip("taux:Q", format=".1f")])
        colonne.altair_chart(style_graphique(barres_etiquetees(barres, "taux"), 300), width="stretch")
    st.info("L'écart entre femmes et hommes **grandit avec le diplôme**, et les diplômés du supérieur sont "
            "**plus touchés à la campagne qu'en ville** : les emplois qualifiés y sont rares.", icon=":material/lightbulb:")

    section("Évolution de l'écart femmes / hommes depuis 2006")
    choix = st.segmented_control("Diplôme", ["Niveau supérieur", "Niveau moyen", "Sans diplôme", "Ensemble"],
                                 default="Niveau supérieur", label_visibility="collapsed") or "Niveau supérieur"
    serie = sql(f"""SELECT trimestre, femmes AS Femmes, hommes AS Hommes FROM gold_ecart_sexe
                    WHERE diplome = '{choix}' ORDER BY trimestre""")
    serie["trimestre"] = pd.to_datetime(serie["trimestre"])
    serie = serie.melt(id_vars="trimestre", var_name="sexe", value_name="taux")
    st.altair_chart(style_graphique(courbes(serie, "trimestre", "taux", "sexe", ["Femmes", "Hommes"],
                                            [FEMMES, HOMMES], temporel=True), 320), width="stretch")


elif page.endswith("Âge et sexe"):
    entete("Chômage selon l'âge", "Les jeunes sont de loin les plus exposés, surtout depuis la crise sanitaire.")
    ordre = ["15 - 24", "25 - 34", "35 - 44", "45 et plus"]
    teintes = ["#0b3c7a", BLEU, "#7fb2ee", "#b9d3f5"]
    age = sql("SELECT annee, age, taux_moyen FROM gold_age_annuel WHERE age != 'Ensemble' ORDER BY annee")
    annee = st.select_slider("Année", options=sorted(int(a) for a in age.annee.unique()),
                             value=int(age.annee.max()))
    choisie = age[age.annee == annee]
    barres = alt.Chart(choisie).mark_bar(cornerRadiusTopLeft=6, cornerRadiusTopRight=6, size=60).encode(
        x=alt.X("age:N", title="Tranche d'âge", sort=ordre, axis=alt.Axis(labelAngle=0)),
        y=alt.Y("taux_moyen:Q", title="Taux de chômage (%)", scale=alt.Scale(domain=[0, 45])),
        color=alt.Color("age:N", legend=None, scale=alt.Scale(domain=ordre, range=teintes)),
        tooltip=["age", alt.Tooltip("taux_moyen:Q", format=".1f", title="Taux (%)")])
    etiquettes = barres.mark_text(dy=-10, fontSize=15, fontWeight="bold", color=ENCRE).encode(
        text=alt.Text("taux_moyen:Q", format=".1f"))
    g, d = st.columns([1, 1.4])
    with g:
        section(f"Photo {annee}")
        st.altair_chart(style_graphique(barres + etiquettes, 330), width="stretch")
    with d:
        section("Évolution 2006-2025")
        st.altair_chart(style_graphique(courbes(age, "annee", "taux_moyen", "age", ordre, teintes), 330),
                        width="stretch")

    section("Âge × sexe au dernier trimestre")
    detail = sql("""SELECT DISTINCT age, sexe, taux FROM gold_dernier_trimestre
                    WHERE source = 'i4252' AND age != 'Ensemble' AND sexe != 'Ensemble'""")
    detail["sexe"] = detail["sexe"].map({"Féminin": "Femmes", "Masculin": "Hommes"})
    carte = alt.Chart(detail).mark_rect(cornerRadius=6).encode(
        x=alt.X("age:N", title=None, sort=ordre, axis=alt.Axis(labelAngle=0, orient="top")),
        y=alt.Y("sexe:N", title=None),
        color=alt.Color("taux:Q", title="Taux (%)", scale=alt.Scale(scheme="oranges")),
        tooltip=["age", "sexe", alt.Tooltip("taux:Q", format=".1f")])
    texte = carte.mark_text(fontSize=17, fontWeight="bold").encode(
        text=alt.Text("taux:Q", format=".1f"),
        color=alt.condition(alt.datum.taux > 25, alt.value("white"), alt.value(ENCRE)))
    st.altair_chart(style_graphique(carte + texte, 170), width="stretch")


elif page.endswith("Régions"):
    entete("Chômage par région", "Le Sud et l'Oriental, presque deux fois au-dessus de la moyenne nationale.")
    annee = st.select_slider("Année", options=list(range(2015, 2026)), value=2025)
    region = sql(f"""SELECT rang, region, taux, ecart_national, femmes, hommes, ecart_sexe
                     FROM gold_region WHERE annee = {annee} AND taux IS NOT NULL ORDER BY rang""")
    national = float((region.taux - region.ecart_national).iloc[0])
    region["position"] = region["ecart_national"].apply(
        lambda e: "Au-dessus du national" if e > 0 else "En dessous du national")
    barres = alt.Chart(region).mark_bar(cornerRadiusEnd=5, height=22).encode(
        y=alt.Y("region:N", sort=list(region.sort_values("taux", ascending=False).region), title=None, axis=alt.Axis(labelLimit=220)),
        x=alt.X("taux:Q", title="Taux de chômage (%)"),
        color=alt.Color("position:N", title=None, scale=alt.Scale(
            domain=["Au-dessus du national", "En dessous du national"], range=[ORANGE, BLEU])),
        tooltip=["region", alt.Tooltip("taux:Q", format=".1f"),
                 alt.Tooltip("ecart_national:Q", format="+.1f", title="Écart au national"),
                 alt.Tooltip("femmes:Q", format=".1f"), alt.Tooltip("hommes:Q", format=".1f")])
    ligne_nat = alt.Chart(pd.DataFrame({"x": [national]})).mark_rule(
        color=ENCRE, strokeDash=[5, 4], strokeWidth=1.5).encode(x="x:Q")
    g, d = st.columns([1.3, 1])
    with g:
        section(f"Taux {annee} · ligne pointillée = national ({national:.1f} %)")
        st.altair_chart(style_graphique(barres_etiquetees(barres, "taux") + ligne_nat, 380), width="stretch")
    with d:
        section("Écart femmes − hommes (points)")
        ecart = alt.Chart(region).mark_bar(cornerRadiusEnd=5, height=22, color=FEMMES).encode(
            y=alt.Y("region:N", sort=list(region.sort_values("ecart_sexe", ascending=False).region), title=None, axis=alt.Axis(labelLimit=220)),
            x=alt.X("ecart_sexe:Q", title="Points de pourcentage"),
            tooltip=["region", alt.Tooltip("femmes:Q", format=".1f"), alt.Tooltip("hommes:Q", format=".1f")])
        st.altair_chart(style_graphique(barres_etiquetees(ecart, "ecart_sexe", "+.1f"), 380), width="stretch")

    section("Carte schématique des régions")
    tuiles = pd.DataFrame([("Tanger-Tétouan-Al Hoceïma", 2, 0, "Tanger-Tétouan"), ("Rabat-Salé-Kénitra", 1, 1, "Rabat-Salé"),
                           ("Fès-Meknès", 2, 1, "Fès-Meknès"), ("Oriental", 3, 1, "Oriental"),
                           ("Casablanca-Settat", 0, 2, "Casablanca"), ("Béni Mellal-Khénifra", 1, 2, "Béni Mellal"),
                           ("Drâa-Tafilalet", 2, 2, "Drâa-Tafilalet"), ("Marrakech-Safi", 0, 3, "Marrakech-Safi"),
                           ("Souss-Massa", 1, 3, "Souss-Massa"), ("Régions du Sud", 0, 4, "Régions du Sud")],
                          columns=["region", "colonne", "ligne", "court"])
    tuiles = tuiles.merge(region[["region", "taux", "ecart_national"]], on="region", how="left")
    base_tuiles = alt.Chart(tuiles).encode(
        x=alt.X("colonne:O", axis=None), y=alt.Y("ligne:O", axis=None))
    cases = base_tuiles.mark_rect(cornerRadius=14, stroke="white", strokeWidth=6).encode(
        color=alt.Color("taux:Q", title="Taux (%)", scale=alt.Scale(scheme="orangered")),
        tooltip=["region", alt.Tooltip("taux:Q", format=".1f"), alt.Tooltip("ecart_national:Q", format="+.1f")])
    noms = base_tuiles.mark_text(dy=-12, fontSize=12, fontWeight="bold").encode(
        text="court:N", color=alt.condition(alt.datum.taux > 16, alt.value("white"), alt.value(ENCRE)))
    valeurs_tuiles = base_tuiles.mark_text(dy=10, fontSize=18, fontWeight="bold").encode(
        text=alt.Text("taux:Q", format=".1f"),
        color=alt.condition(alt.datum.taux > 16, alt.value("white"), alt.value(ENCRE)))
    g2, d2 = st.columns([1.2, 1])
    g2.altair_chart(style_graphique(cases + noms + valeurs_tuiles, 470).properties(width="container"),
                    width="stretch")
    d2.markdown(f"""<div class="carte" style="margin-top:2rem"><div class="kpi-label">Lecture</div>
        <div class="verdict" style="margin-top:.5rem">Chaque case est une région, placée à peu près à sa
        position géographique, du nord (en haut) au sud (en bas). Plus la case est <b>foncée</b>, plus le
        chômage est élevé en {annee}.</div><div class="kpi-note" style="margin-top:.8rem">Le HCP publie ensemble
        les trois régions du Sud (Guelmim-Oued Noun, Laâyoune-Sakia El Hamra, Dakhla-Oued Ed-Dahab).</div></div>""",
                unsafe_allow_html=True)

    section("Carte de chaleur 2015-2025")
    tout = sql("SELECT region, annee, taux FROM gold_region")
    chaleur = alt.Chart(tout).mark_rect(cornerRadius=3).encode(
        x=alt.X("annee:O", title=None, axis=alt.Axis(labelAngle=0, orient="top")),
        y=alt.Y("region:N", title=None, sort=alt.EncodingSortField("taux", op="mean", order="descending"),
                axis=alt.Axis(labelLimit=220)),
        color=alt.Color("taux:Q", title="Taux (%)", scale=alt.Scale(scheme="orangered")),
        tooltip=["region", "annee", alt.Tooltip("taux:Q", format=".1f")])
    st.altair_chart(style_graphique(chaleur + chaleur.mark_text(fontSize=11).encode(
        text=alt.Text("taux:Q", format=".0f"),
        color=alt.condition(alt.datum.taux > 16, alt.value("white"), alt.value(ENCRE))), 380), width="stretch")


elif page.endswith("Rejouer le flux"):
    entete("Rejouer le flux en temps réel",
           "Les 80 trimestres publiés par le HCP, rejoués comme les micro-lots de Spark Structured Streaming.")
    serie = sql("""SELECT trimestre, periode, diplome, taux FROM silver_chomage
                   WHERE source = 'i4248' AND sexe = 'Ensemble' ORDER BY trimestre""")
    serie["trimestre"] = pd.to_datetime(serie["trimestre"])
    trimestres = sorted(serie["trimestre"].unique())
    debut, fin = trimestres[0], trimestres[-1]

    commandes = st.columns([1, 1, 2])
    lancer = commandes[0].button("Lancer le flux", type="primary", icon=":material/play_arrow:")
    vitesse = commandes[1].segmented_control("Vitesse", ["Lente", "Normale", "Rapide"], default="Normale",
                                             label_visibility="collapsed") or "Normale"
    pause = {"Lente": .35, "Normale": .15, "Rapide": .04}[vitesse]
    zone_chiffres, zone_graphique = st.empty(), st.empty()

    def afficher(position):
        actuel = trimestres[position]
        vu = serie[serie["trimestre"] <= actuel]
        dernier = vu[vu["trimestre"] == actuel].set_index("diplome")["taux"]
        periode = vu[vu["trimestre"] == actuel]["periode"].iloc[0]
        cartes = "".join(
            f"""<div class="carte" style="flex:1"><div class="kpi-label">{nom}</div>
                <div class="kpi-valeur" style="color:{COULEURS_DIPLOME[nom]}">{dernier.get(nom, float('nan')):.1f} %</div></div>"""
            for nom in ["Ensemble", "Sans diplôme", "Niveau moyen", "Niveau supérieur"])
        zone_chiffres.markdown(f"""<div style="display:flex;gap:1rem;align-items:stretch;margin-bottom:1rem">
            <div class="carte" style="flex:1.1;background:{NUIT};border:none">
            <div class="kpi-label" style="color:#9fb3d9">Micro-lot {position + 1} / {len(trimestres)}</div>
            <div class="kpi-valeur" style="color:white">{periode}</div>
            <div style="height:6px;background:rgba(255,255,255,.15);border-radius:4px;margin-top:.6rem">
            <div style="height:6px;width:{(position + 1) / len(trimestres) * 100:.0f}%;background:{ORANGE};
            border-radius:4px"></div></div></div>{cartes}</div>""", unsafe_allow_html=True)
        graphique = alt.Chart(vu).mark_line(strokeWidth=2.5, interpolate="monotone").encode(
            x=alt.X("trimestre:T", title=None, scale=alt.Scale(domain=[debut, fin]),
                    axis=alt.Axis(format="%Y", labelAngle=0)),
            y=alt.Y("taux:Q", title="Taux de chômage (%)", scale=alt.Scale(domain=[0, max(32, float(serie["taux"].max()) + 2)])),
            color=alt.Color("diplome:N", title=None, scale=alt.Scale(domain=list(COULEURS_DIPLOME),
                                                                    range=list(COULEURS_DIPLOME.values()))))
        tete = alt.Chart(vu[vu["trimestre"] == actuel]).mark_circle(size=90).encode(
            x="trimestre:T", y="taux:Q", color=alt.Color("diplome:N", legend=None,
                                                         scale=alt.Scale(domain=list(COULEURS_DIPLOME),
                                                                         range=list(COULEURS_DIPLOME.values()))))
        zone_graphique.altair_chart(style_graphique(graphique + tete, 380), width="stretch")

    if lancer:
        for position in range(len(trimestres)):
            afficher(position)
            time.sleep(pause)
        st.success("Flux terminé : les 80 trimestres ont été reçus, comme dans la table Bronze (4 320 lignes).",
                   icon=":material/task_alt:")
    else:
        afficher(len(trimestres) - 1)
        st.caption("Cliquez sur « Lancer le flux » pour rejouer l'arrivée des trimestres depuis 2006.")


elif page.endswith("Prévisions et alertes"):
    entete("Prévisions et groupes à surveiller",
           "Les alertes viennent de Spark SQL ; le risque futur est estimé par une régression logistique MLlib.")
    alertes = sql("""SELECT diplome, age, sexe, milieu, taux_un_an_avant, taux, variation_annuelle, niveau_alerte
                     FROM gold_alertes ORDER BY variation_annuelle DESC""")
    g, d = st.columns([1, 1.2])
    with g:
        section(f"{ic('notifications_active')} {len(alertes)} alertes au dernier trimestre")
        for _, a in alertes.iterrows():
            couleur = "#b42318" if a.niveau_alerte == "forte hausse" else ORANGE
            st.markdown(f"""<div class="alerte" style="--c:{couleur}"><div>
                <div class="groupe">{nom_groupe(a)}</div>
                <div class="detail">{a.taux_un_an_avant:.1f} % il y a un an · {a.niveau_alerte}</div></div>
                <div class="valeur">{a.taux:.1f} %<br><span class="pastille hausse">{ic("trending_up")} {a.variation_annuelle:+.1f} pt</span>
                </div></div>""", unsafe_allow_html=True)
    with d:
        section(f"{ic('online_prediction')} Risque d'alerte au prochain trimestre")
        risques = sql("""SELECT diplome, age, sexe, milieu, taux, proba_alerte
                         FROM gold_risques WHERE alerte_prevue ORDER BY proba_alerte DESC""")
        risques["groupe"] = risques.apply(nom_groupe, axis=1)
        risques = risques.drop_duplicates("groupe").head(12)
        risque = alt.Chart(risques).mark_bar(cornerRadiusEnd=5, height=18).encode(
            y=alt.Y("groupe:N", sort=list(risques.sort_values("proba_alerte", ascending=False).groupe), title=None, axis=alt.Axis(labelLimit=280)),
            x=alt.X("proba_alerte:Q", title="Probabilité d'alerte", scale=alt.Scale(domain=[0, 1]),
                    axis=alt.Axis(format="%")),
            color=alt.Color("proba_alerte:Q", legend=None, scale=alt.Scale(scheme="oranges", domain=[0, 1])),
            tooltip=["groupe", alt.Tooltip("taux:Q", title="Taux actuel", format=".1f"),
                     alt.Tooltip("proba_alerte:Q", title="Probabilité", format=".0%")])
        st.altair_chart(style_graphique(barres_etiquetees(risque, "proba_alerte", ".0%"), 420), width="stretch")
        st.caption("Seuil de décision : 20 %. Sur 2023-2025, le modèle repère 8 dégradations sur 10.")

    section(f"{ic('query_stats')} Prévision du taux au trimestre suivant (régression linéaire MLlib)")
    previsions = sql("SELECT diplome, age, sexe, milieu, taux, prevision, evolution_prevue FROM gold_previsions")
    previsions["Groupe"] = previsions.apply(nom_groupe, axis=1)
    st.dataframe(previsions[["Groupe", "taux", "prevision", "evolution_prevue"]]
                 .drop_duplicates("Groupe").sort_values("prevision", ascending=False),
                 hide_index=True, width="stretch", height=330,
                 column_config={"taux": st.column_config.NumberColumn("Taux actuel", format="%.1f %%"),
                                "prevision": st.column_config.ProgressColumn("Prévision", format="%.1f %%",
                                                                              min_value=0, max_value=60),
                                "evolution_prevue": st.column_config.NumberColumn("Évolution", format="%+.1f pt")})


elif page.endswith("Simulateur MLlib"):
    entete("Simulateur de prévision", "Le modèle MLlib entraîné sur Kaggle, rechargé et exécuté en direct par Spark.")
    if MOTEUR != "Spark":
        st.warning("Le simulateur a besoin de Spark, indisponible sur ce serveur. Les autres pages "
                   "fonctionnent avec le moteur de secours.")
    else:
        @st.cache_resource(show_spinner="Chargement du modèle MLlib…")
        def charger_modele():
            from pyspark.ml import PipelineModel
            dossier = "/tmp/modeles"
            if not os.path.exists(dossier):
                zipfile.ZipFile(f"{DOSSIER}/modeles.zip").extractall(dossier)
            return PipelineModel.load(f"{dossier}/regression_taux")
        modele = charger_modele()

        g, d = st.columns([1.2, 1])
        with g:
            section("Profil du groupe")
            a, b = st.columns(2)
            diplome = a.selectbox("Diplôme", ["Niveau supérieur", "Niveau moyen", "Sans diplôme", "Ensemble"])
            sexe = b.selectbox("Sexe", ["Ensemble", "Féminin", "Masculin"])
            milieu = a.selectbox("Milieu", ["Ensemble", "Urbain", "Rural"])
            trimestre = b.selectbox("Trimestre actuel", [1, 2, 3, 4], index=3, format_func=lambda t: f"T{t}")
            section("Situation observée")
            taux = st.slider("Taux actuel (%)", 0.0, 60.0, 25.7, 0.1)
            precedent = st.slider("Taux du trimestre précédent (%)", 0.0, 60.0, 25.7, 0.1)
            un_an = st.slider("Taux un an avant (%)", 0.0, 60.0, 25.9, 0.1)

        ligne = CONNEXION.createDataFrame(
            [(diplome, "Ensemble", sexe, milieu, trimestre, taux, precedent, un_an)],
            "diplome string, age string, sexe string, milieu string, num_trimestre int, "
            "taux double, taux_precedent double, taux_un_an_avant double")
        prevision = modele.transform(ligne).first()["prediction"]
        ecart = prevision - taux
        with d:
            sens = "hausse" if ecart > 0 else "baisse"
            st.markdown(f"""<div class="carte risque" style="margin-top:3.2rem;text-align:center">
                <div class="sur-titre">Taux prévu au trimestre suivant</div>
                <h1 style="font-size:4.2rem;margin:.6rem 0">{prevision:.1f} %</h1>
                <span class="pastille {sens}" style="font-size:.95rem">{fleche(ecart)} {ecart:+.1f} pt</span>
                <p style="margin:1.1rem auto 0;font-size:.9rem">Régression linéaire Spark MLlib · erreur moyenne
                sur 2023-2025 : 0,92 point</p></div>""", unsafe_allow_html=True)


elif page.endswith("Architecture Big Data"):
    entete("Architecture Big Data", "De l'API du portail data.gov.ma jusqu'à cette application.")
    colonnes = st.columns([1, .22, 1, .22, 1, .22, 1, .22, 1])
    etapes = [("travel_explore", "Collecte", "API CKAN data.gov.ma · 5 fiches HCP · journal metadata.json"),
              ("bolt", "Streaming", "Structured Streaming · un trimestre par micro-lot · checkpoint"),
              ("layers", "Bronze → Silver", "Parquet · dédoublonnage · fonctions de fenêtre LAG"),
              ("psychology", "Gold + MLlib", "9 tables Gold · régression et classification"),
              ("insights", "Restitution", "Streamlit + Spark · Databricks")]
    for i, (icone, nom, desc) in enumerate(etapes):
        colonnes[i * 2].markdown(f"""<div class="etape"><div class="icone">{ic(icone)}</div>
            <div class="nom">{nom}</div><div class="desc">{desc}</div></div>""", unsafe_allow_html=True)
        if i < len(etapes) - 1:
            colonnes[i * 2 + 1].markdown(f'<div class="fleche">{ic("arrow_forward")}</div>', unsafe_allow_html=True)

    section("Comparaison des modèles MLlib (période de test 2023-2025)")
    couleurs_type = alt.Scale(domain=["Retenu", "Référence", "Autre"], range=[VERT, GRIS, "#c9d3e3"])
    regression = pd.DataFrame({"Modèle": ["Régression linéaire", "Même valeur (référence)", "Forêt aléatoire", "GBT"],
                               "MAE": [0.92, 1.07, 1.33, 1.38], "RMSE": [1.45, 1.75, 2.44, 2.41],
                               "Type": ["Retenu", "Référence", "Autre", "Autre"]})
    classif = pd.DataFrame({"Modèle": ["Logistique (seuil 0,2)", "Alerte actuelle (référence)", "GBT",
                                       "Logistique (seuil 0,5)", "Forêt aléatoire"],
                            "F1": [0.50, 0.45, 0.37, 0.33, 0.26], "Rappel": [0.80, 0.47, 0.31, 0.25, 0.20],
                            "Type": ["Retenu", "Référence", "Autre", "Autre", "Autre"]})
    g, d = st.columns(2)
    with g:
        st.markdown("**Régression · erreur moyenne (MAE)** · plus c'est court, mieux c'est")
        barres = alt.Chart(regression).mark_bar(cornerRadiusEnd=5, height=24).encode(
            y=alt.Y("Modèle:N", sort=list(regression["Modèle"]), title=None, axis=alt.Axis(labelLimit=220)),
            x=alt.X("MAE:Q", title="Points de pourcentage"),
            color=alt.Color("Type:N", legend=None, scale=couleurs_type), tooltip=["Modèle", "MAE", "RMSE"])
        st.altair_chart(style_graphique(barres_etiquetees(barres, "MAE", ".2f"), 220), width="stretch")
    with d:
        st.markdown("**Classification · score F1 (classe alerte)** · plus c'est long, mieux c'est")
        barres = alt.Chart(classif).mark_bar(cornerRadiusEnd=5, height=24).encode(
            y=alt.Y("Modèle:N", sort=list(classif["Modèle"]), title=None, axis=alt.Axis(labelLimit=220)),
            x=alt.X("F1:Q", title="Score F1", scale=alt.Scale(domain=[0, .6])),
            color=alt.Color("Type:N", legend=None, scale=couleurs_type), tooltip=["Modèle", "F1", "Rappel"])
        st.altair_chart(style_graphique(barres_etiquetees(barres, "F1", ".2f"), 220), width="stretch")

    section("Volumétrie des tables")
    tables = sorted(os.path.basename(f)[:-4] for f in glob.glob(f"{DOSSIER}/*.csv"))
    volumes = pd.DataFrame({"Table": tables,
                            "Couche": ["Gold" if t.startswith("gold") else "Silver" if t.startswith("silver")
                                       else "Brute" for t in tables],
                            "Lignes": [len(pd.read_csv(f"{DOSSIER}/{t}.csv")) for t in tables]})
    st.dataframe(volumes, hide_index=True, width="stretch",
                 column_config={"Lignes": st.column_config.ProgressColumn("Lignes", format="%d",
                                                                          min_value=0, max_value=4320)})


elif page.endswith("Explorateur SQL"):
    entete("Explorateur SQL", f"Interrogez directement les tables avec le moteur {MOTEUR}.")
    tables = sorted(os.path.basename(f)[:-4] for f in glob.glob(f"{DOSSIER}/*.csv"))
    st.markdown(" ".join(f'<span class="pastille neutre" style="margin:2px">{t}</span>' for t in tables),
                unsafe_allow_html=True)
    exemples = {
        "Classement des régions en 2025":
            "SELECT rang, region, taux, ecart_sexe\nFROM gold_region\nWHERE annee = 2025\nORDER BY rang",
        "Les 10 groupes les plus touchés":
            "SELECT diplome, age, sexe, milieu, taux\nFROM gold_dernier_trimestre\nORDER BY taux DESC\nLIMIT 10",
        "Effet du Covid sur le chômage national":
            "SELECT annee, ROUND(AVG(taux), 1) AS taux\nFROM silver_chomage\n"
            "WHERE source = 'i4248' AND diplome = 'Ensemble' AND sexe = 'Ensemble'\n"
            "  AND annee BETWEEN 2018 AND 2023\nGROUP BY annee\nORDER BY annee",
    }
    exemple = st.selectbox("Exemples de requêtes", list(exemples))
    requete = st.text_area("Requête SQL", exemples[exemple], height=160)
    if st.button("Exécuter", type="primary", icon=":material/play_arrow:"):
        if not requete.strip().lower().startswith("select"):
            st.error("Seules les requêtes SELECT sont autorisées.")
        else:
            try:
                resultat = sql(requete)
                st.success(f"{len(resultat)} ligne(s) · moteur {MOTEUR}")
                st.dataframe(resultat, width="stretch", hide_index=True)
            except Exception as erreur:
                st.error(f"Erreur : {erreur}")


couleur_moteur = "#30d158" if MOTEUR == "Spark" else "#ff9f0a"
st.markdown(f'<div class="pied"><span class="point" style="background:{couleur_moteur}"></span>Moteur : <b>{MOTEUR}</b>'
            ' · Données HCP, Enquête nationale sur l\'emploi (data.gov.ma), 2006-2025'
            '<br>Projet Big Data · 5ᵉ année IA & Data · Apache Spark · Kaggle · Databricks · Streamlit</div>',
            unsafe_allow_html=True)
