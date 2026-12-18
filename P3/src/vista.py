# EJ1
def mostrar_tipo_cambio(cambio):
    print("Tipo de cambio EUR/USD:", cambio)

def mostrar_fecha_hora(fecha, hora, dia_semana):
    print("Fecha:", fecha)
    print("Hora:", hora)
    print("Día de la semana:", dia_semana)


# EJ2 
def mostrar_streaming(datos):
    datos.pprint()

def mostrar_fin_streaming():
    print("Streaming detenido por inactividad.")


def mostrar_total_cotizaciones(cotizaciones):
    print("Total de cotizaciones recibidas:", len(cotizaciones))


def mostrar_dataframe(df):
    df.printSchema()
    df.show(20, truncate=False)
    print("Total de filas:", df.count())